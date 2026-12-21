"""Wire-up de l'endpoint de lecture des méta-périodes (ADR-0027, #227).

Résout le contexte mensuel (loaders DuckDB par défaut via `contexte_du_mois`),
filtre la facturation mensuelle sur le mois cible (+ RSC optionnelles) et projette
les colonnes du **contrat v1** (champs déjà portés par `PeriodeMeta`).

Le réglementaire suit la règle ADR-0027 : *montant € quand electricore possède
l'assiette, taux quand l'ERP la possède.* → `cta_eur` (assiette = `turpe_fixe_eur`,
possédée par electricore) en € ; `taux_accise_eur_mwh` en taux (assiette accise = le
facturé, possédé par l'ERP — pas d'`accise_eur` ici). ERP-agnostique : aucun import
`integrations/odoo` (ADR-0016). L'intégrité (`source_hash`) arrive en #229.
"""

import dataclasses
import logging

import polars as pl
from electricore_client.models import CONTRAT_VERSION_META_PERIODES

from electricore.api.serializers import empreinte_contenu
from electricore.api.services import sante_service
from electricore.core.builds.contexte_mensuel import contexte_du_mois
from electricore.core.loaders import c15
from electricore.core.models.cadrans import CADRANS, CADRANS_PRINCIPAUX, col_energie, col_index, famille_cadrans
from electricore.core.pipelines.accise import load_accise_rules
from electricore.core.pipelines.cta import ajouter_cta
from electricore.core.pipelines.etat_enedis import ajouter_formule_du_mois
from electricore.core.pipelines.taux import ajouter_taux_en_vigueur

logger = logging.getLogger(__name__)

# Version du contrat exposée dans l'enveloppe (#229). Bump sur rupture (cf. ADR-0027,
# évolution additive — un ajout de colonne optionnelle ne change pas la version).
# v2 (#317/#327, ADR-0033) : retrait cassant de `data_complete` / `coverage_abo` /
# `coverage_energie`, remplacés par les verdicts jumeaux `qualite` + `statut_communication`.
# v3 (#360, ADR-0038) : ajout (additif) du tableau imbriqué `releves_utilises` par
# méta-période + extension de `source_hash` à ce tableau. Bump car le contrat gagne un bloc.
CONTRAT_VERSION = CONTRAT_VERSION_META_PERIODES  # source unique : le client (ADR-0043)

# Colonnes du contrat v2 — sous-ensemble de `PeriodeMeta` + bloc réglementaire (#228).
COLONNES_CONTRAT: tuple[str, ...] = (
    "ref_situation_contractuelle",
    "pdl",
    "mois_annee",
    "debut",
    "fin",
    "nb_jours",
    "puissance_moyenne_kva",
    "formule_tarifaire_acheminement",
    # Formule du premier jour de la période et son changement éventuel (#783, ADR-0059).
    "formule_tarifaire_fournisseur",
    "date_changement_formule_fournisseur",
    "nouvelle_formule_tarifaire_fournisseur",
    # Énergies des cadrans principaux (base, hp, hc, pointe), dérivées de cadrans.py (#837) :
    # l'ordre entre dans les empreintes `source_hash`. Pointe (ADR-0061, #819) : vide hors
    # option pointe ; son ajout additif (contrat v3 gardé) a changé une fois les empreintes.
    *(col_energie(cadran) for cadran in CADRANS_PRINCIPAUX),
    "ventilation_hp_hc_complete",
    "turpe_fixe_eur",
    "turpe_variable_eur",
    "cta_eur",
    "taux_accise_eur_mwh",
    "has_changement",
    # Verdicts méta jumeaux — qualité (ADR-0033) + communication (ADR-0036). Remplacent
    # `data_complete` / `coverage_*` (retirés en v2, ADR-0033) : `qualite` distingue
    # réel/estimé/incalculable, `statut_communication` route l'énergie.
    "qualite",
    "statut_communication",
)

# Registres d'index RÉELS exposés dans la trace (ADR-0038), dérivés de la SOURCE UNIQUE
# des cadrans (`cadrans.py`, ADR-0035 §1) : les 8 registres canoniques (base, hp, hc + les
# 4 saisonniers hph/hch/hpb/hcb du C4/Tempo, + pointe). Seuls les NON-NULS d'un relevé ressortent —
# et comme le mart ne synthétise jamais (`pivot_cadrans` ne pose un index que si le cadran
# est présent dans le flux), un registre exposé est toujours un cadran que le compteur
# affiche réellement (jamais de cadran agrégé synthétisé).
REGISTRES_REELS: tuple[str, ...] = tuple(col_index(cadran) for cadran in CADRANS)

# Colonnes lues dans `releves_utilises` (forme *Chronologie des relevés*, ADR-0029).
_COLONNES_RELEVE: tuple[str, ...] = (
    "ref_situation_contractuelle",
    "date_releve",
    "ordre_index",
    "releve_id",
    "nature_index",
    # Label d'origine : `source` distingue télérelevé (R151/R64) vs relevé d'événement C15 ;
    # `evenement_declencheur` (porté nativement au mart depuis flux_c15) en précise la cause.
    "source",
    "evenement_declencheur",
    # Calendrier de comptage du compteur au moment du relevé — source de `famille_cadrans`
    # (#603), déjà porté par la chronologie pour toutes les sources, aucun changement dbt.
    "id_calendrier_distributeur",
    *REGISTRES_REELS,
)

# Qualités pour lesquelles le mois porte des relevés bornants — l'invariant plein-ou-rien
# d'ADR-0038 : `releves_utilises` non vide ⟺ `qualite ∈ {réelle, estimée}` ; tout le reste
# (incalculable, null, inconnu) ⟹ `[]`.
_QUALITES_AVEC_RELEVES: frozenset[str] = frozenset({"réelle", "estimée"})


def _objet_releve(ligne: dict) -> dict:
    """Projette une ligne de relevé sur l'objet de contrat (ADR-0038).

    `{ releve_id, date_releve (ISO), nature_index, origine_releve, [evenement],
    [famille_cadrans], <registres réels non nuls> }`.

    - `origine_releve` (label, demande Virgile) : `événementiel` si le relevé vient d'un
      événement contractuel C15 (`source = flux_C15`), `périodique` pour un télérelevé
      automatique (R151/R64). Pour un relevé **événementiel**, `evenement` précise la cause
      (code C15 brut `Nature_Evenement`, ex. `MCT` = changement) ; un périodique n'a pas de
      clé `evenement`.
    - `famille_cadrans` (#603) : calendrier de comptage du compteur au moment de **ce**
      relevé (grain relevé, pas période — cf. glossaire *Famille de cadrans*, CONTEXT.md),
      mappé depuis `id_calendrier_distributeur` par `cadrans.famille_cadrans` (source
      unique DI→famille, ADR-0035 §1). Absente si le calendrier est inconnu ou `null`.
    - Un registre nul n'est pas exposé (registres réels uniquement — jamais de cadran
      synthétisé). `date_releve` est rendue en ISO8601 pour un payload + un `source_hash`
      déterministes.
    """
    date_releve = ligne["date_releve"]
    evenementiel = ligne.get("source") == "flux_C15"
    objet = {
        "releve_id": ligne["releve_id"],
        "date_releve": date_releve.isoformat() if hasattr(date_releve, "isoformat") else date_releve,
        "nature_index": ligne["nature_index"],
        "origine_releve": "événementiel" if evenementiel else "périodique",
    }
    if evenementiel and ligne.get("evenement_declencheur") is not None:
        objet["evenement"] = ligne["evenement_declencheur"]
    famille = famille_cadrans(ligne.get("id_calendrier_distributeur"))
    if famille is not None:
        objet["famille_cadrans"] = famille
    for registre in REGISTRES_REELS:
        if ligne.get(registre) is not None:
            objet[registre] = ligne[registre]
    return objet


def _slicer_releves_utilises(releves: pl.LazyFrame, periodes: pl.DataFrame) -> list[list[dict]]:
    """Découpe `releves_utilises` par méta-période et applique l'invariant ADR-0038.

    Pour chaque ligne de `periodes` (ordre préservé) : `[]` si `qualite` n'est pas dans
    `{réelle, estimée}` (plein-ou-rien), sinon les relevés de la même RSC dont la
    `date_releve` borne le mois (`debut <= date_releve <= fin`, MCT compris — non borné à
    2 entrées), projetés en objets de contrat. Un relevé sans identité (`releve_id` null,
    relevé interrogé absent) n'est jamais exposé.
    """
    nombre = periodes.height
    disponibles = set(releves.collect_schema().names())
    if not set(_COLONNES_RELEVE).issubset(disponibles):
        # Frame vide / sans les colonnes attendues (tests réglementaires) → aucune trace.
        return [[] for _ in range(nombre)]

    rel = (
        releves.filter(pl.col("releve_id").is_not_null())
        .select(_COLONNES_RELEVE)
        .sort(["ref_situation_contractuelle", "date_releve", "ordre_index"])
        .collect()
    )
    par_rsc: dict[str, list[dict]] = {}
    for ligne in rel.iter_rows(named=True):
        par_rsc.setdefault(ligne["ref_situation_contractuelle"], []).append(ligne)

    traces: list[list[dict]] = []
    for periode in periodes.iter_rows(named=True):
        if periode["qualite"] not in _QUALITES_AVEC_RELEVES:
            traces.append([])
            continue
        debut, fin = periode["debut"], periode["fin"]
        traces.append(
            [
                _objet_releve(ligne)
                for ligne in par_rsc.get(periode["ref_situation_contractuelle"], [])
                if debut <= ligne["date_releve"] <= fin
            ]
        )
    return traces


def _charger_c15() -> pl.DataFrame:
    """Événements C15 du parc (seam IO, monkeypatché en test).

    Entre le déploiement de #783 et l'ingestion suivante, la table n'a pas encore la colonne
    `formule_tarifaire_fournisseur` : la formule sort vide (l'ERP garde la sienne, comme avant) plutôt que de
    bloquer la facturation. `POST /perimetre/etat-enedis`, lui, refuse cette base.
    """
    df = c15().collect()
    if "formule_tarifaire_fournisseur" not in df.columns:
        logger.warning(
            "flux_c15 sans formule_tarifaire_fournisseur : formules du mois vides jusqu'à la prochaine ingestion"
        )
        df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("formule_tarifaire_fournisseur"))
    return df


def _signalements_par_rsc(contexte) -> dict[str, list[dict]]:
    """Signalements `contrat_mois` du mois, par RSC — le chemin de `GET /sante` (#787, #833, ADR-0060)."""
    par_rsc: dict[str, list[dict]] = {}
    for s in sante_service.signalements_lus(sujet="contrat_mois", contexte=contexte):
        par_rsc.setdefault(s.sujet.ref_situation_contractuelle, []).append(dataclasses.asdict(s))
    return par_rsc


def meta_periodes(mois: str | None = None, rsc: list[str] | None = None) -> tuple[str, pl.DataFrame]:
    """Méta-périodes du mois cible, projetées sur le contrat v1.

    Args:
        mois: format `YYYY-MM-DD` (premier jour du mois). `None` → dernier mois
            disponible.
        rsc: filtre optionnel sur une liste de `ref_situation_contractuelle`.

    Returns:
        `(mois_résolu, df)` — le mois effectif (`YYYY-MM-DD`) porté par le contexte,
        et le DataFrame des méta-périodes du mois, colonnes du contrat v1 — vide si le mois
        demandé n'a aucune période sur une base qui en a.

    Raises:
        AucunePeriodeCalculee: base sans aucune période (503 `precondition`, handler central).
    """
    contexte = contexte_du_mois(mois)

    lf = contexte.periodes_du_mois.lazy()
    if rsc:
        lf = lf.filter(pl.col("ref_situation_contractuelle").is_in(rsc))

    lf = ajouter_formule_du_mois(lf, _charger_c15())

    # Bloc réglementaire (#228) : CTA en montant € (assiette electricore), accise en
    # taux seul (assiette ERP). Les deux s'appuient sur `debut` pour le taux en vigueur.
    lf = ajouter_cta(lf)
    lf = ajouter_taux_en_vigueur(lf, load_accise_rules(), date_col="debut", taux_col="taux_accise_eur_mwh")

    df = lf.select(COLONNES_CONTRAT).collect()

    # Bloc imbriqué `releves_utilises` (trace d'index légale, ADR-0038, #360). Colonne
    # `pl.Object` : tableau de longueur variable par ligne (irrégulier, registres réels
    # uniquement) — `to_dicts()` le rend tel quel à l'enveloppe JSON.
    traces = _slicer_releves_utilises(contexte.releves_utilises, df)
    df = df.with_columns(pl.Series("releves_utilises", traces, dtype=pl.Object))

    # `source_hash` : kernel commun (#625, `api/serializers/hash.py`) — hash de contenu
    # sur toutes les colonnes du contrat **et le tableau imbriqué `releves_utilises`**
    # (ADR-0038, #360), en dernière colonne. Sensible à toute dérive d'un index
    # **imprimé**, d'une nature ou d'une identité — même à delta kWh du mois constant
    # (reset compteur, correction ±k aux deux bornes). Outille l'upsert non destructif
    # côté Odoo : skip-si-inchangé + détection de dérive sous verrou (ADR-0027/0038).
    hash_source = empreinte_contenu(df, [*COLONNES_CONTRAT, "releves_utilises"])
    df = df.with_columns(hash_source.alias("source_hash"))

    # Signalements du contrat sur le mois (#787, ADR-0060) : ajoutés APRÈS l'empreinte, donc
    # hors `source_hash` — un signalement qui va et vient n'est pas un fait facturable qui change.
    par_rsc = _signalements_par_rsc(contexte)
    signalements = [par_rsc.get(rsc, []) for rsc in df["ref_situation_contractuelle"]]
    return contexte.mois, df.with_columns(pl.Series("signalements", signalements, dtype=pl.Object))
