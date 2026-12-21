"""
Modèles Pandera Polars pour les agrégats intermédiaires.

Ce module définit les structures de données intermédiaires utilisées
dans les pipelines de transformation, notamment pour les agrégations
mensuelles avant la jointure finale.
"""

import pandera.polars as pa
import polars as pl
from pandera.engines.polars_engine import DateTime

from electricore.core.models.cadrans import CADRANS_PRINCIPAUX, col_energie


class AbonnementMensuel(pa.DataFrameModel):
    """
    Modèle pour les abonnements agrégés par mois.

    Résultat de l'agrégation des périodes d'abonnement avec puissance
    moyenne pondérée par le nombre de jours.
    """

    # Clés d'agrégation
    ref_situation_contractuelle: pl.Utf8 = pa.Field(nullable=False)
    pdl: pl.Utf8 = pa.Field(nullable=False)
    mois_annee: pl.Utf8 = pa.Field(nullable=False, str_matches=r"^\d{4}-\d{2}$")  # ex: "2025-03"

    # Bornes temporelles du mois
    debut: DateTime = pa.Field(nullable=False, dtype_kwargs={"time_unit": "us", "time_zone": "Europe/Paris"})
    fin: DateTime = pa.Field(nullable=False, dtype_kwargs={"time_unit": "us", "time_zone": "Europe/Paris"})

    # Paramètres tarifaires agrégés
    puissance_moyenne_kva: pl.Float64 = pa.Field(nullable=False, ge=0.0)
    formule_tarifaire_acheminement: pl.Utf8 = pa.Field(nullable=False)
    nb_jours: pl.Int32 = pa.Field(nullable=False, ge=1)

    # Montants TURPE fixe
    turpe_fixe_eur: pl.Float64 | None = pa.Field(nullable=True, ge=0.0)

    # Métadonnées d'agrégation
    nb_sous_periodes_abo: pl.Int32 = pa.Field(nullable=False, ge=1)
    has_changement_abo: pl.Boolean = pa.Field(nullable=False)

    # Mémo optionnel pour lisibilité
    memo_puissance: pl.Utf8 | None = pa.Field(nullable=True)

    class Config:
        strict = False
        coerce = True


class EnergieMensuel(pa.DataFrameModel):
    """
    Modèle pour les énergies agrégées par mois.

    Résultat de l'agrégation des périodes d'énergie avec sommes simples
    des cadrans horaires.
    """

    # Clés d'agrégation
    ref_situation_contractuelle: pl.Utf8 = pa.Field(nullable=False)
    pdl: pl.Utf8 = pa.Field(nullable=False)
    mois_annee: pl.Utf8 = pa.Field(nullable=False, str_matches=r"^\d{4}-\d{2}$")  # ex: "2025-03"

    # Bornes temporelles du mois
    debut: DateTime = pa.Field(nullable=False, dtype_kwargs={"time_unit": "us", "time_zone": "Europe/Paris"})
    fin: DateTime = pa.Field(nullable=False, dtype_kwargs={"time_unit": "us", "time_zone": "Europe/Paris"})

    # Énergies consommées par cadran en kWh (sommes mensuelles)
    # Une par cadran principal, DÉRIVÉES de `CADRANS_PRINCIPAUX` (ADR-0035 §1, #837). La
    # pointe (ADR-0061) reste vide sans option pointe (C5), jamais remplie à 0.
    vars().update({col_energie(cadran): pa.Field(nullable=True, ge=0.0) for cadran in CADRANS_PRINCIPAUX})
    __annotations__.update({col_energie(cadran): pl.Float64 | None for cadran in CADRANS_PRINCIPAUX})

    # Montants TURPE variable en euros
    turpe_variable_eur: pl.Float64 | None = pa.Field(nullable=True, ge=0.0)

    # Métadonnées d'agrégation
    nb_sous_periodes_energie: pl.Int32 = pa.Field(nullable=False, ge=0)
    has_changement_energie: pl.Boolean = pa.Field(nullable=False)

    # Verdicts méta jumeaux (axes orthogonaux), remplaçant data_complete/coverage (ADR-0033).
    # Qualité (ADR-0033) : rollup pire-gagne des sous-périodes. Communication (ADR-0036) :
    # plein-ou-rien sur le segment actif.
    qualite: pl.Utf8 | None = pa.Field(nullable=True, isin=["réelle", "estimée", "incalculable"])
    statut_communication: pl.Utf8 | None = pa.Field(nullable=True, isin=["communicante", "non_communicante"])
    # HP et HC séparés sur toute la période (#783) : faux si le compteur ne compte qu'en Base.
    ventilation_hp_hc_complete: pl.Boolean | None = pa.Field(nullable=True)

    class Config:
        strict = False
        coerce = True
