"""État Enedis des contrats d'un ERP, **sans état** (#783, ADR-0059).

L'ERP envoie ses RSC et recopie ce qu'Enedis en dit. Une seule lecture rend trois choses :
l'état des contrats cités, les RSC en service qu'il n'a pas citées, et l'état du dernier
mois révolu. Le calcul est dans `core/pipelines/etat_enedis.py` ; ici, les lectures et les
refus. Une base incomplète ou en cours d'ingestion est **refusée**, jamais servie à moitié :
l'ERP prendrait un contrat manquant pour un fait.

ERP-agnostique (ADR-0016) : les RSC de l'appelant sont des identifiants opaques.
"""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
from electricore_client.models import CONTRAT_VERSION_ETAT_ENEDIS
from fastapi import HTTPException

from electricore.api.services import ingestion_service
from electricore.core.builds.contexte_mensuel import AucunePeriodeCalculee, contexte_du_mois
from electricore.core.loaders import c15, dernieres_dates_releves
from electricore.core.loaders.duckdb import ENTREES_C15, DuckDBLockError
from electricore.core.pipelines.etat_enedis import etat_contrats, points_sans_contrat
from electricore.core.pipelines.perimetre import presence_perimetre

_PARIS = ZoneInfo("Europe/Paris")

# Colonnes de `flux_c15` arrivées avec #783 : absentes d'une base bâtie par une version antérieure.
_COLONNES_REQUISES = {"formule_tarifaire_fournisseur", "code_postal"}


def _base_incomplete(motif: str) -> HTTPException:
    return HTTPException(
        503,
        f"Base incomplète : {motif}. Relancer l'ingestion, puis réessayer.",
        headers={"X-Error-Kind": "precondition"},
    )


def _refuser_si_ingestion_en_cours() -> None:
    """Entre deux modèles dbt la base n'est pas verrouillée mais mélange ancien et nouveau."""
    if ingestion_service.is_running():
        raise DuckDBLockError("Job d'ingestion en cours")


def _periodes_du_mois(mois: dt.date, horizon: dt.datetime) -> pl.DataFrame:
    """Méta-périodes du mois ; base sans période → frame vide, la règle « contrats attendus » tranche."""
    try:
        return contexte_du_mois(mois.isoformat(), horizon=horizon).periodes_du_mois
    except AucunePeriodeCalculee:
        return pl.DataFrame(
            schema={c: pl.Utf8 for c in ("ref_situation_contractuelle", "statut_communication", "qualite")}
        )


def _charger(mois: dt.date, horizon: dt.datetime) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, dt.datetime]]:
    """Événements C15, méta-périodes du mois, dernière date de relevé par source (seam IO)."""
    return (
        c15().collect(),
        _periodes_du_mois(mois, horizon),
        dict(dernieres_dates_releves().collect().iter_rows()),
    )


def etat_enedis(rsc: list[str], aujourd_hui: dt.date | None = None) -> dict:
    """État des contrats cités, points sans contrat et état du mois (forme `EtatEnedis`).

    Args:
        rsc: toutes les `ref_situation_contractuelle` de l'ERP.
        aujourd_hui: jour de référence ; `None` → aujourd'hui à Paris (seule lecture d'horloge).

    Raises:
        DuckDBLockError: ingestion en cours (503 `ingestion-lock`).
        HTTPException: base incomplète (503 `precondition`).
    """
    aujourd_hui = aujourd_hui or dt.datetime.now(_PARIS).date()
    horizon = dt.datetime(aujourd_hui.year, aujourd_hui.month, 1, tzinfo=_PARIS)
    mois = (horizon.date() - dt.timedelta(days=1)).replace(day=1)

    _refuser_si_ingestion_en_cours()
    try:
        evenements, periodes, dernieres_dates = _charger(mois, horizon)
    except (FileNotFoundError, duckdb.CatalogException) as e:
        raise _base_incomplete("base ou table absente") from e
    _refuser_si_ingestion_en_cours()

    if evenements.is_empty():
        raise _base_incomplete("aucun événement C15")
    if manquantes := _COLONNES_REQUISES - set(evenements.columns):
        raise _base_incomplete(f"colonnes absentes de flux_c15 ({', '.join(sorted(manquantes))})")

    # Seule une RSC dont on a reçu l'entrée a des périodes (grille FACTURATION de `spine_contrat`).
    entrees = evenements.filter(pl.col("evenement_declencheur").is_in(ENTREES_C15))
    attendues = presence_perimetre(evenements).filter(
        pl.col("ref_situation_contractuelle").is_in(entrees["ref_situation_contractuelle"].to_list())
        & (pl.col("debut") < horizon.date())
        & (pl.col("fin").is_null() | (pl.col("fin") > mois))
    )
    if periodes.is_empty() and not attendues.is_empty():
        raise _base_incomplete(f"aucune période calculée pour {mois:%Y-%m}")

    communicants = periodes.filter(
        pl.col("ref_situation_contractuelle").is_in(rsc) & (pl.col("statut_communication") == "communicante")
    )
    nb_incalculables = communicants.filter(pl.col("qualite") == "incalculable").height
    return {
        "contract_version": CONTRAT_VERSION_ETAT_ENEDIS,
        "contrats": etat_contrats(evenements, rsc).to_dicts(),
        "points_sans_contrat": points_sans_contrat(evenements, rsc, aujourd_hui).to_dicts(),
        "mois": {
            "mois": mois,
            "nb_communicants": communicants.height,
            "nb_incalculables": nb_incalculables,
            "part_incalculable": nb_incalculables / communicants.height if communicants.height else None,
            "dernier_releve_r151": _jour(dernieres_dates.get("flux_R151")),
            "dernier_releve_r64": _jour(dernieres_dates.get("flux_R64")),
        },
    }


def _jour(instant: dt.datetime | None) -> dt.date | None:
    return instant.date() if instant else None
