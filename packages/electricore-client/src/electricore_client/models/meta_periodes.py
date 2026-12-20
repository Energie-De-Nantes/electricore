"""Modèles de contrat des méta-périodes mensuelles (contrat v3, ADR-0027/0038).

Miroir de `meta_periodes_service.COLONNES_CONTRAT` + `source_hash` + le tableau
imbriqué `releves_utilises` (ADR-0038). Conventions de typage (ADR-0034) : les
index de compteur (`index_*_kwh`) sont des **entiers** (kWh entier au boundary
dbt) ; les énergies (`energie_*_kwh`) et montants (`*_eur`) sont des **flottants**.

`model_config = extra="ignore"` : le contrat est additif-tolérant — un serveur
plus récent qui ajoute une colonne ne casse pas un client plus ancien.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

from .sante import Signalement

# Version du contrat (cf. meta_periodes_service.CONTRAT_VERSION). Source unique.
CONTRAT_VERSION_META_PERIODES = 3


class ObjetReleve(BaseModel):
    """Un relevé d'index utilisé pour borner une méta-période (ADR-0038).

    Seuls les registres réellement affichés par le compteur ressortent (les
    autres sont absents, pas null). `evenement` n'est présent que pour un relevé
    d'origine événementielle (C15). `famille_cadrans` (#603) porte le calendrier de
    comptage de CE relevé (grain relevé, pas période) ; absent si inconnu.
    """

    model_config = ConfigDict(extra="ignore")

    releve_id: str
    date_releve: str
    nature_index: str | None = None
    origine_releve: str | None = None
    evenement: str | None = None

    # Calendrier de comptage du compteur au moment de CE relevé (grain relevé, pas
    # période — glossaire *Famille de cadrans*, CONTEXT.md, #603). Absent si le calendrier
    # est inconnu ou hors des trois DI connus (DI000001/2/3) — Odoo garde son inférence en
    # repli dans ce cas.
    famille_cadrans: Literal["base", "hp_hc", "4_cadrans"] | None = None

    # Registres réels (index_*_kwh) — entiers (ADR-0034), seuls les non-nuls émis.
    index_base_kwh: int | None = None
    index_hp_kwh: int | None = None
    index_hc_kwh: int | None = None
    index_hph_kwh: int | None = None
    index_hch_kwh: int | None = None
    index_hpb_kwh: int | None = None
    index_hcb_kwh: int | None = None
    # Pointe (ADR-0061) : options C4/HTA « avec pointe », absente en C5.
    index_pointe_kwh: int | None = None


class PeriodeMeta(BaseModel):
    """Méta-période mensuelle d'un contrat — agrégat valorisé (contrat v3).

    Quantités physiques + montants réseau (pas de prix fournisseur). Porte la
    trace d'index imbriquée `releves_utilises` (ADR-0038) et `source_hash`
    (intégrité de contenu, ADR-0027/0038).
    """

    model_config = ConfigDict(extra="ignore")

    ref_situation_contractuelle: str
    pdl: str
    mois_annee: str
    debut: str
    fin: str
    nb_jours: int
    puissance_moyenne_kva: float | None = None
    formule_tarifaire_acheminement: str | None = None

    # Formule tarifaire fournisseur du mois (#783, ADR-0059) : celle du premier jour de la période (le 1er,
    # ou l'entrée), vide si Enedis ne la donne pas. Si elle change ensuite dans le mois,
    # la date du dernier changement et la nouvelle formule — qui jouera le mois suivant.
    formule_tarifaire_fournisseur: Literal["base", "hp_hc"] | None = None
    date_changement_formule_fournisseur: str | None = None
    nouvelle_formule_tarifaire_fournisseur: Literal["base", "hp_hc"] | None = None

    # Énergies (kWh) — flottants (ADR-0034). Elles couvrent tout le mois, sauf HP et HC quand
    # `ventilation_hp_hc_complete` est faux : le compteur n'a compté qu'en Base sur une partie
    # du mois, et seule `energie_base_kwh` est entière. Vide si le mois est incalculable.
    energie_base_kwh: float | None = None
    energie_hp_kwh: float | None = None
    energie_hc_kwh: float | None = None
    # Pointe (ADR-0061) : hors synthèse HP/HC, vide sans option pointe (C5).
    energie_pointe_kwh: float | None = None
    ventilation_hp_hc_complete: bool | None = None

    # Montants réseau (€) — flottants.
    turpe_fixe_eur: float | None = None
    turpe_variable_eur: float | None = None
    cta_eur: float | None = None

    # Taux accise (€/MWh) — flottant (taux, pas montant : assiette possédée par l'ERP).
    taux_accise_eur_mwh: float | None = None

    has_changement: bool | None = None

    # Verdicts méta jumeaux (qualité ADR-0033 / communication ADR-0036) — valeurs
    # closes du contrat (#589), accents et underscore exacts.
    qualite: Literal["réelle", "estimée", "incalculable"] | None = None
    statut_communication: Literal["communicante", "non_communicante"] | None = None

    # Trace d'index légale (ADR-0038) — imbriquée, requise (peut être vide).
    releves_utilises: list[ObjetReleve] = []

    # Signalements du contrat sur ce mois (#787, ADR-0060) — HORS `source_hash` : l'ERP
    # remplace le tableau à chaque tirage, même à empreinte inchangée. Vide quand rien.
    signalements: list[Signalement] = []

    # Intégrité de contenu (ADR-0027/0038) — requise.
    source_hash: str
