"""`GET /sante` : joue la liste des vérifications et rend leurs signalements (#786, ADR-0060).

Sans état : tout est recalculé à l'appel. ERP-agnostique (ADR-0016).
"""

import dataclasses
import datetime as dt

from electricore_client.models import CONTRAT_VERSION_SANTE

from electricore.api.services.etat_enedis_service import _base_incomplete
from electricore.core.builds.contexte_mensuel import ContexteMensuel, contexte_du_mois
from electricore.core.loaders import dernieres_dates_releves
from electricore.core.sante import VERIFICATIONS, Signalement


def _dernieres_dates() -> dict[str, dt.datetime]:
    """Dernière date de relevé par source (seam IO)."""
    return dict(dernieres_dates_releves().collect().iter_rows())


def _charger(mois: str | None) -> tuple[ContexteMensuel, dict[str, dt.datetime]]:
    """Contexte du mois et dernière date de relevé par source (seam IO)."""
    return contexte_du_mois(mois), _dernieres_dates()


def signalements(contexte: ContexteMensuel, dernieres_dates: dict[str, dt.datetime]) -> list[Signalement]:
    """Joue toutes les vérifications sur un contexte déjà chargé (partagé avec les méta-périodes)."""
    return [s for verification in VERIFICATIONS for s in verification(contexte, dernieres_dates)]


def sante(mois: dt.date | None = None, sujet: str | None = None, code: str | None = None) -> dict:
    """Signalements du mois (forme `Sante`), filtrés par type de sujet et par code.

    Args:
        mois: un jour du mois voulu ; `None` → dernier mois disponible.

    Raises:
        HTTPException: aucun mois disponible (503 `precondition`) : pas de « rien à signaler »
            sur une base sans période.
    """
    contexte, dernieres_dates = _charger(mois.replace(day=1).isoformat() if mois else None)
    if contexte.mois == "None":  # `charger()` rend `str(None)` quand aucune période n'existe
        raise _base_incomplete("aucune période calculée")
    return {
        "contract_version": CONTRAT_VERSION_SANTE,
        "mois": contexte.mois,
        "signalements": [
            dataclasses.asdict(s)
            for s in signalements(contexte, dernieres_dates)
            if (sujet is None or s.sujet.type == sujet) and (code is None or s.code == code)
        ],
    }
