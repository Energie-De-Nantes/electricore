"""`GET /sante` : joue la liste des vérifications et rend leurs signalements (#786, ADR-0060).

Sans état : tout est recalculé à l'appel. ERP-agnostique (ADR-0016).
"""

import dataclasses
import datetime as dt

import duckdb
import polars as pl
from electricore_client.models import CONTRAT_VERSION_SANTE

from electricore.api.services import ingestion_service
from electricore.api.services.etat_enedis_service import _PARIS, _base_incomplete
from electricore.core.builds.contexte_mensuel import ContexteMensuel, contexte_du_mois
from electricore.core.loaders import (
    audit_sequences,
    dernieres_dates_releves,
    derniers_releves_contrats,
    mesures_sans_cadran,
)
from electricore.core.peremption import avertissements_peremption
from electricore.core.sante import VERIFICATIONS, Signalement, Sujet
from electricore.core.sante.verifications import classe_sans_cadran, sequence_manquante

Lectures = tuple[dict[str, dt.datetime], dict[str, dt.datetime]]


def _lectures() -> Lectures:
    """Dernière date de relevé par source, puis par contrat : deux requêtes agrégées (seam IO)."""
    return (
        dict(dernieres_dates_releves().collect().iter_rows()),
        dict(derniers_releves_contrats().collect().iter_rows()),
    )


def _charger(mois: str | None) -> tuple[ContexteMensuel, *Lectures]:
    """Contexte du mois et ce que lisent les vérifications (seam IO)."""
    return contexte_du_mois(mois), *_lectures()


def signalements(
    contexte: ContexteMensuel, dernieres_dates: dict[str, dt.datetime], derniers_releves: dict[str, dt.datetime]
) -> list[Signalement]:
    """Joue toutes les vérifications sur un contexte déjà chargé (partagé avec les méta-périodes)."""
    return [s for verification in VERIFICATIONS for s in verification(contexte, dernieres_dates, derniers_releves)]


def job_ingestion_en_echec() -> list[Signalement]:
    """Un signalement par job en échec au registre des jobs (en mémoire : perdu au redémarrage)."""
    return [
        Signalement(
            code="job_ingestion_en_echec",
            sujet=Sujet(type="exploitation", designation=job.id),
            mesures={"job_id": job.id, "mode": job.mode, "date": job.started_at, "erreur": (job.error or "")[-1000:]},
        )
        for job in ingestion_service._jobs.values()
        if job.status == ingestion_service.StatutIngestion.failed
    ]


def taux_perime() -> list[Signalement]:
    """Un signalement par taux régulé présumé périmé, au jour de Paris (vérification de `GET /taxes/peremption`)."""
    return [
        Signalement(
            code="taux_perime",
            sujet=Sujet(type="referentiel", designation=a.taxe),
            mesures={
                "taxe": a.taxe,
                "attendu_depuis": a.attendu_depuis,
                "dernier_start": a.dernier_start,
                "consigne": a.consigne,
            },
        )
        for a in avertissements_peremption(dt.datetime.now(_PARIS).date())
    ]


SUJETS_SANS_MOIS = ("exploitation", "referentiel", "flux")


def _audit_sequences() -> pl.DataFrame:
    """Vue d'audit des séquences Enedis (seam IO).

    Absente (ou base absente) tant que toutes ses tables brutes n'ont pas atterri
    (`construire_dbt()`) : rien à lire, donc aucun trou à signaler.
    """
    try:
        return audit_sequences().collect()
    except (duckdb.CatalogException, FileNotFoundError):
        return pl.DataFrame(schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"])


def _mesures_sans_cadran() -> pl.DataFrame:
    """Mesures du mart `mesures_par_classe` sans cadran (seam IO).

    Absent (ou base absente) avant le premier `dbt build` : rien à lire, rien à signaler.
    """
    try:
        return mesures_sans_cadran().collect()
    except (duckdb.CatalogException, FileNotFoundError):
        return pl.DataFrame(
            schema={c: pl.Utf8 for c in ("flux", "pdl", "cote", "id_calendrier", "classe_temporelle", "cadran")}
            | {"valeur": pl.Int64}
        )


def sante(mois: dt.date | None = None, sujet: str | None = None, code: str | None = None) -> dict:
    """Signalements du mois (forme `Sante`), filtrés par type de sujet et par code.

    Args:
        mois: un jour du mois voulu ; `None` → dernier mois disponible. Ignoré quand `sujet`
            est dans `SUJETS_SANS_MOIS` : rien n'est chargé et l'enveloppe porte `mois=None`.

    Raises:
        HTTPException: aucune période calculée pour le mois (503 `precondition`) : pas de
            « rien à signaler » sur une base sans période ni sur un mois hors des données.
    """
    # Exploitation, référentiel et flux ne dépendent pas du mois : rendus quel que soit `mois`, et
    # sans charger le contexte quand le filtre ne demande qu'eux (`mois` de l'enveloppe → `None`).
    trouves = job_ingestion_en_echec() + taux_perime()
    mois_calcule = None
    if sujet not in SUJETS_SANS_MOIS:
        contexte, *lectures = _charger(mois.replace(day=1).isoformat() if mois else None)
        mois_calcule = contexte.mois
        # `charger()` rend `str(None)` quand aucune période n'existe ; un mois demandé peut n'en avoir aucune.
        if (
            mois_calcule == "None"
            or contexte.facturation_mensuelle.filter(
                pl.col("debut").dt.truncate("1mo").dt.date() == dt.date.fromisoformat(mois_calcule)
            ).is_empty()
        ):
            raise _base_incomplete("aucune période calculée pour ce mois")
        trouves = signalements(contexte, *lectures) + trouves
    if sujet in (None, "flux"):
        trouves += sequence_manquante(_audit_sequences()) + classe_sans_cadran(_mesures_sans_cadran())
    return {
        "contract_version": CONTRAT_VERSION_SANTE,
        "mois": mois_calcule,
        "signalements": [
            dataclasses.asdict(s)
            for s in trouves
            if (sujet is None or s.sujet.type == sujet) and (code is None or s.code == code)
        ],
    }
