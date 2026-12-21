"""Calculateur TURPE variable **sans état** : Odoo fournit l'assiette (ADR-0030, #247).

`POST /facturation/turpe-variable` est une **évaluation de fonction**, pas un feed :
l'appelant prête les énergies par cadran (+ FTA + `debut`), electricore applique la
formule réglementaire (`ajouter_turpe_variable`) et renvoie le **montant** €. Columnar-
natif (une passe Polars sur le lot), indépendant de l'ordre.

ERP-agnostique ([ADR-0016](docs/adr/0016-core-erp-agnostique.md)) : aucun import
`integrations.odoo` ; l'`id` opaque fourni par l'appelant n'est **jamais** interprété,
seulement ré-émis à côté du montant.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
from electricore_client.models import CONTRAT_VERSION_TURPE_VARIABLE

from electricore.core.models.cadrans import CADRANS, col_energie
from electricore.core.pipelines.turpe import ajouter_turpe_variable_par_ligne

PARIS = ZoneInfo("Europe/Paris")

# Version du contrat exposée dans l'enveloppe (cf. méta-périodes). Bump sur rupture ;
# un ajout de champ optionnel reste additif et ne change pas la version.
CONTRAT_VERSION = CONTRAT_VERSION_TURPE_VARIABLE  # source unique : le client (ADR-0043)

# Colonnes d'énergie attendues dans la requête (les 8 cadrans de CADRANS, nullables → 0).
# La pointe est acceptée mais n'a pas de prix (hors CADRANS_TARIFES, core/pipelines/turpe.py).
COLONNES_ENERGIE: tuple[str, ...] = tuple(col_energie(c) for c in CADRANS)


def calculer_turpe_variable(lignes: list[dict]) -> list[dict]:
    """Montant TURPE variable € (ou motif d'erreur) pour chaque ligne du lot (#247, #251).

    Args:
        lignes: lot de dicts `{id, formule_tarifaire_acheminement, debut,
            energie_*_kwh}`. Les 8 cadrans sont optionnels (absents/`None` → 0) ;
            la pointe est acceptée mais non tarifée (hors `CADRANS_TARIFES`).
            `debut` est un `datetime` (tz-aware ou naïf, normalisé Europe/Paris).

    Returns:
        Liste, dans l'ordre d'entrée, de `{id, turpe_variable_eur}` (succès) **ou**
        `{id, error}` (FTA inconnue / aucune règle pour la date) — xor par `id`, jamais
        de silent-drop (ADR-0030). L'`id` est ré-émis tel quel.
    """
    if not lignes:
        return []

    lf = _frame_assiette(lignes)
    resultat = ajouter_turpe_variable_par_ligne(lf).collect()
    return [
        {"id": row["id"], "error": row["error"]}
        if row["error"] is not None
        else {"id": row["id"], "turpe_variable_eur": row["turpe_variable_eur"]}
        for row in resultat.to_dicts()
    ]


def _frame_assiette(lignes: list[dict]) -> pl.LazyFrame:
    """Construit le LazyFrame attendu par `ajouter_turpe_variable` à partir du lot.

    `debut` est porté en datetime tz `Europe/Paris` (sélection temporelle de la règle) ;
    les cadrans absents sont matérialisés en colonnes Float64 nulles.
    """
    data: dict[str, list] = {
        "id": [ligne["id"] for ligne in lignes],
        "formule_tarifaire_acheminement": [ligne["formule_tarifaire_acheminement"] for ligne in lignes],
    }
    for col in COLONNES_ENERGIE:
        data[col] = [ligne.get(col) for ligne in lignes]

    debut = pl.Series("debut", [_normaliser_paris(ligne["debut"]) for ligne in lignes])
    return pl.LazyFrame(data).with_columns(
        debut.dt.convert_time_zone("Europe/Paris"),
        *[pl.col(col).cast(pl.Float64) for col in COLONNES_ENERGIE],
    )


def _normaliser_paris(debut: datetime) -> datetime:
    """`debut` → instant tz-aware Europe/Paris (un naïf est *interprété* en heure de Paris)."""
    return debut.replace(tzinfo=PARIS) if debut.tzinfo is None else debut.astimezone(PARIS)
