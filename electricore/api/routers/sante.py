"""Router de la santé : les signalements du mois (#786, ADR-0060).

Des faits sans gravité ni mémoire : le lecteur trie. Modèles single-sourcés dans
`electricore_client` (ADR-0043).
"""

import datetime as dt
from typing import Annotated

from electricore_client.models import CONTRAT_VERSION_SANTE, Sante, TypeSujet
from fastapi import APIRouter, Depends, Query, Response

from electricore.api.security import get_current_api_key
from electricore.api.services.sante_service import sante

router = APIRouter(tags=["sante"])


# `def` et non `async def` : plusieurs secondes de calcul, à sortir de la boucle d'événements.
@router.get("/sante", response_model=Sante)
def get_sante(
    response: Response,
    mois: Annotated[
        dt.date | None, Query(examples=["2026-05-01"], description="Mois (défaut : dernier mois disponible)")
    ] = None,
    sujet: Annotated[TypeSujet | None, Query(description="Ne garder que ce type de sujet")] = None,
    code: Annotated[str | None, Query(examples=["borne_manquante"], description="Ne garder que ce code")] = None,
    api_key: str = Depends(get_current_api_key),
) -> dict:
    """Signalements du mois : un code stable, un sujet, les chiffres mesurés (JSON enveloppé).

    **Authentification requise** (`X-API-Key`).

    Tout est recalculé à l'appel. Une liste vide veut dire « rien à signaler ». Aucune
    gravité : retenir une facture, alerter ou ignorer est le tri du lecteur, et un code
    inconnu de lui reste un fait à montrer.
    """
    response.headers["X-Contract-Version"] = str(CONTRAT_VERSION_SANTE)
    return sante(mois=mois, sujet=sujet, code=code)
