"""`GET /sante` : joue la liste des vérifications et rend leurs signalements (#786, ADR-0060).

Sans état : tout est recalculé à l'appel. ERP-agnostique (ADR-0016).
"""

import dataclasses
import datetime as dt

from electricore_client.models import CONTRAT_VERSION_SANTE

from electricore.api.services import ingestion_service
from electricore.api.services.etat_enedis_service import _base_incomplete
from electricore.core.builds.contexte_mensuel import ContexteMensuel, contexte_du_mois
from electricore.core.loaders import dernieres_dates_releves
from electricore.core.peremption import avertissements_peremption
from electricore.core.sante import VERIFICATIONS, Signalement, Sujet


def _dernieres_dates() -> dict[str, dt.datetime]:
    """Dernière date de relevé par source (seam IO)."""
    return dict(dernieres_dates_releves().collect().iter_rows())


def _charger(mois: str | None) -> tuple[ContexteMensuel, dict[str, dt.datetime]]:
    """Contexte du mois et dernière date de relevé par source (seam IO)."""
    return contexte_du_mois(mois), _dernieres_dates()


def signalements(contexte: ContexteMensuel, dernieres_dates: dict[str, dt.datetime]) -> list[Signalement]:
    """Joue toutes les vérifications sur un contexte déjà chargé (partagé avec les méta-périodes)."""
    return [s for verification in VERIFICATIONS for s in verification(contexte, dernieres_dates)]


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
    """Un signalement par taux régulé présumé périmé, à la date du jour (check de `GET /taxes/peremption`)."""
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
        for a in avertissements_peremption(dt.date.today())
    ]


SUJETS_SANS_MOIS = ("exploitation", "referentiel")


def sante(mois: dt.date | None = None, sujet: str | None = None, code: str | None = None) -> dict:
    """Signalements du mois (forme `Sante`), filtrés par type de sujet et par code.

    Args:
        mois: un jour du mois voulu ; `None` → dernier mois disponible. Ignoré quand `sujet`
            est dans `SUJETS_SANS_MOIS` : rien n'est chargé et l'enveloppe porte `mois=None`.

    Raises:
        HTTPException: aucun mois disponible (503 `precondition`) : pas de « rien à signaler »
            sur une base sans période.
    """
    # Exploitation et référentiel ne dépendent pas du mois : rendus quel que soit `mois`, et sans
    # charger le contexte quand le filtre ne demande qu'eux (`mois` de l'enveloppe → `None`).
    trouves = job_ingestion_en_echec() + taux_perime()
    mois_calcule = None
    if sujet not in SUJETS_SANS_MOIS:
        contexte, dernieres_dates = _charger(mois.replace(day=1).isoformat() if mois else None)
        if contexte.mois == "None":  # `charger()` rend `str(None)` quand aucune période n'existe
            raise _base_incomplete("aucune période calculée")
        mois_calcule = contexte.mois
        trouves = signalements(contexte, dernieres_dates) + trouves
    return {
        "contract_version": CONTRAT_VERSION_SANTE,
        "mois": mois_calcule,
        "signalements": [
            dataclasses.asdict(s)
            for s in trouves
            if (sujet is None or s.sujet.type == sujet) and (code is None or s.code == code)
        ],
    }
