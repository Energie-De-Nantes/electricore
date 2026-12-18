"""Router de l'état Enedis : un ERP POST ses RSC et recopie la réponse (#783, ADR-0059).

Étend à tout l'état d'un contrat le motif de `POST /perimetre/sorties` : le lot vient du
consommateur, electricore rend des faits Enedis. Réponse en JSON enveloppé avec
`contract_version`, auth `X-API-Key`. Le `response_model` filtre la sortie sur le contrat :
rien d'autre que ses champs ne peut sortir du C15.

Les modèles sont **single-sourcés** dans `electricore_client` (ADR-0043).
"""

from electricore_client.models import CONTRAT_VERSION_ETAT_ENEDIS, EtatEnedis, EtatEnedisRequest
from fastapi import APIRouter, Depends, Response

from electricore.api.security import get_current_api_key
from electricore.api.services.etat_enedis_service import etat_enedis

router = APIRouter(tags=["perimetre"])


# `def` et non `async def` : plusieurs secondes de calcul, à sortir de la boucle d'événements.
@router.post("/perimetre/etat-enedis", response_model=EtatEnedis)
def post_etat_enedis(
    requete: EtatEnedisRequest,
    response: Response,
    api_key: str = Depends(get_current_api_key),
) -> dict:
    """État Enedis des contrats cités, points sans contrat et état du mois (JSON enveloppé).

    **Authentification requise** (`X-API-Key`).

    Envoyer **toutes** ses RSC en un appel : `points_sans_contrat` est la différence entre le
    périmètre en service et ce lot. Une RSC inconnue revient avec `connue: false` ; une valeur
    qu'Enedis ne donne pas est `null`. Rien n'est comparé ni mémorisé.

    503 si une ingestion tourne (`X-Error-Kind: ingestion-lock`) ou si la base est
    incomplète (`precondition`) : jamais un état partiel.
    """
    response.headers["X-Contract-Version"] = str(CONTRAT_VERSION_ETAT_ENEDIS)
    return etat_enedis(requete.rsc)
