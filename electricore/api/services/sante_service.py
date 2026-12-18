"""`GET /sante` : joue la liste des vérifications et rend leurs signalements (#786, ADR-0060).

Sans état : tout est recalculé à l'appel. ERP-agnostique (ADR-0016).
"""

import dataclasses
import datetime as dt

import duckdb
import polars as pl
from electricore_client.models import CONTRAT_VERSION_SANTE

from electricore.api.services.etat_enedis_service import _base_incomplete
from electricore.core.builds.contexte_mensuel import ContexteMensuel, contexte_du_mois
from electricore.core.loaders import audit_sequences, dernieres_dates_releves
from electricore.core.sante import VERIFICATIONS
from electricore.core.sante.verifications import sequence_manquante


def _charger(mois: str | None) -> tuple[ContexteMensuel, dict[str, dt.datetime]]:
    """Contexte du mois et dernière date de relevé par source (seam IO)."""
    return contexte_du_mois(mois), dict(dernieres_dates_releves().collect().iter_rows())


def _audit_sequences() -> pl.DataFrame:
    """Vue d'audit des séquences Enedis (seam IO).

    Absente tant que toutes ses tables brutes n'ont pas atterri (`construire_dbt()`) :
    rien à lire, donc aucun trou à signaler.
    """
    try:
        return audit_sequences().collect()
    except duckdb.CatalogException:
        return pl.DataFrame(schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"])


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
    signalements = [s for verification in VERIFICATIONS for s in verification(contexte, dernieres_dates)]
    signalements += sequence_manquante(_audit_sequences())  # sujet flux : rendu quel que soit `mois`
    return {
        "contract_version": CONTRAT_VERSION_SANTE,
        "mois": contexte.mois,
        "signalements": [
            dataclasses.asdict(s)
            for s in signalements
            if (sujet is None or s.sujet.type == sujet) and (code is None or s.code == code)
        ],
    }
