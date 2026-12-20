"""`GET /sante` : joue le catalogue des vérifications et rend leurs signalements (#786, #833, ADR-0060).

Sans état : tout est recalculé à l'appel. ERP-agnostique (ADR-0016). Le service choisit les
vérifications, lit l'union de ce qu'elles déclarent lire derrière un seul point de lecture (`_lire`), puis
joue le catalogue de `core/sante/`.
"""

import dataclasses
import datetime as dt
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
from electricore_client.models import CONTRAT_VERSION_SANTE

from electricore.api.services import ingestion_service
from electricore.core.builds.contexte_mensuel import AucunePeriodeCalculee, ContexteMensuel, contexte_du_mois
from electricore.core.loaders import (
    audit_sequences,
    dernieres_dates_releves,
    derniers_releves_contrats,
    mesures_sans_cadran,
)
from electricore.core.peremption import derniers_starts_des_csv
from electricore.core.sante import Lecture, Lectures, Signalement, choisir, jouer, lectures_requises

_PARIS = ZoneInfo("Europe/Paris")


def _audit_sequences() -> pl.DataFrame:
    """Vue d'audit des séquences Enedis.

    Absente (ou base absente) tant que toutes ses tables brutes n'ont pas atterri
    (`construire_dbt()`) : rien à lire, donc aucun trou à signaler.
    """
    try:
        return audit_sequences().collect()
    except (duckdb.CatalogException, FileNotFoundError):
        return pl.DataFrame(schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"])


def _mesures_sans_cadran() -> pl.DataFrame:
    """Mesures du mart `mesures_par_classe` sans cadran.

    Absent (ou base absente) avant le premier `dbt build` : rien à lire, rien à signaler.
    """
    try:
        return mesures_sans_cadran().collect()
    except (duckdb.CatalogException, FileNotFoundError):
        return pl.DataFrame(
            schema={c: pl.Utf8 for c in ("flux", "pdl", "cote", "id_calendrier", "classe_temporelle", "cadran")}
            | {"valeur": pl.Int64}
        )


def _lire(lit: frozenset[Lecture], mois: str | None = None) -> Lectures:
    """Le point de lecture unique : lit ce qui est demandé, rien d'autre (`mois` ne sert qu'au contexte)."""
    lecteurs = {
        "contexte": lambda: contexte_du_mois(mois),
        "dernieres_dates": lambda: dict(dernieres_dates_releves().collect().iter_rows()),
        "derniers_releves": lambda: dict(derniers_releves_contrats().collect().iter_rows()),
        "audit_sequences": _audit_sequences,
        "mesures_sans_cadran": _mesures_sans_cadran,
        "executions_en_echec": ingestion_service.executions_en_echec,
        "jour": lambda: dt.datetime.now(_PARIS).date(),
        "derniers_starts_taux": derniers_starts_des_csv,
    }
    return Lectures(**{lecture: lecteurs[lecture]() for lecture in lit})


def signalements_lus(
    sujet: str | None = None, code: str | None = None, contexte: ContexteMensuel | None = None
) -> list[Signalement]:
    """Signalements des vérifications choisies, après lecture de ce qu'elles lisent.

    Args:
        contexte: contexte mensuel déjà chargé, réutilisé tel quel ; `None` → lu (dernier mois
            disponible) si une vérification choisie le lit.
    """
    lit = lectures_requises(choisir(sujet, code))
    if contexte is None:
        lectures = _lire(lit)
    else:
        lectures = dataclasses.replace(_lire(lit - {"contexte"}), contexte=contexte)
    return jouer(lectures, sujet, code)


def sante(mois: dt.date | None = None, sujet: str | None = None, code: str | None = None) -> dict:
    """Signalements du mois (forme `Sante`), filtrés par type de sujet et par code.

    Args:
        mois: un jour du mois voulu ; `None` → dernier mois disponible. Ignoré quand aucune
            vérification choisie ne lit le contexte du mois : il n'est pas chargé et l'enveloppe
            porte `mois=None`.

    Raises:
        AucunePeriodeCalculee: aucune période calculée pour le mois (503 `precondition`) : pas de
            « rien à signaler » sur une base sans période ni sur un mois hors des données.
    """
    contexte = None
    if "contexte" in lectures_requises(choisir(sujet, code)):
        contexte = _lire(frozenset({"contexte"}), mois.replace(day=1).isoformat() if mois else None).contexte
        # Base sans période : `charger()` a déjà levé. Un mois demandé peut n'en avoir aucune.
        if contexte.periodes_du_mois.is_empty():
            raise AucunePeriodeCalculee("aucune période calculée pour ce mois")
    return {
        "contract_version": CONTRAT_VERSION_SANTE,
        "mois": contexte.mois if contexte else None,
        "signalements": [dataclasses.asdict(s) for s in signalements_lus(sujet, code, contexte)],
    }
