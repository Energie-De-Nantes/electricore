"""
Client HTTP async pour l'API ElectriCore.
Utilisé par le bot Telegram pour appeler les endpoints REST.

Le squelette httpx (ouverture du client, clé API, `raise_for_status`) vit dans
les primitives `_get_json` / `_get_bytes` / `_post_json` (#174) ; les méthodes
publiques ne déclarent que le chemin et le budget de timeout.

Contrat typé (PRD #552, #639) : là où le serveur enforce un modèle de `api.models`
(`response_model`), la méthode client valide le JSON au travers de la **même classe**
et la retourne — contrat de wire interne, partagé in-process. Pour un endpoint
bi-consommateur déjà publié pour la facturiste (provision, #640), le contrat est le
modèle `electricore_client` que le serveur enforce : le bot parse au travers du même.
"""

import httpx
from electricore_client.models import RapportProvision
from pydantic import TypeAdapter

from electricore.api.models import (
    AffaireOuverte,
    AffairesOuvertesResponse,
    CheckOdooResult,
    IngestionJobResponse,
    MillesimeResponse,
)
from electricore.config import runtime

_JOBS = TypeAdapter(list[IngestionJobResponse])
_MILLESIMES = TypeAdapter(list[MillesimeResponse])

# Budgets de timeout par profil d'endpoint (secondes)
TIMEOUT_COURT = 10  # JSON légers : statuts, listes, infos de table
TIMEOUT_EXPORT = 120  # exports XLSX de tables flux
TIMEOUT_LOURD = 300  # livrables calculés : taxes, facturation, check Odoo

# Le bot tourne dans le processus de l'API (aucun service bot dans le compose,
# ADR-0025) : URL de base interne, pas une variable d'env. Le paramètre
# `transport` reste le seam de réintroduction si le bot devient un conteneur séparé.
API_BASE_URL = "http://localhost:8001"


class APIError(Exception):
    """Erreur HTTP de l'API, porteuse du `detail` du corps de réponse (#171).

    `str(e)` est directement affichable à l'opérateur : les handlers du bot
    montrent `str(e)` dans le chat (cf. `livraison._signaler_echec`).
    """

    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


def _lever_pour_statut(r: httpx.Response) -> None:
    """`raise_for_status` enrichi : remonte le `detail` JSON de l'API plutôt
    que la seule ligne de statut httpx (« Server error '503…' for url … »)."""
    try:
        r.raise_for_status()
    except httpx.HTTPStatusError as exc:
        try:
            detail = r.json().get("detail")
        except Exception:
            detail = None
        message = detail if isinstance(detail, str) and detail else str(exc)
        raise APIError(message, status_code=r.status_code) from exc


class ElectriCoreClient:
    """Client async vers l'API ElectriCore."""

    def __init__(self, transport: httpx.AsyncBaseTransport | None = None):
        self._base = API_BASE_URL.rstrip("/")
        cles = runtime.api().cles_valides()
        self._headers = {"X-API-Key": cles[0]} if cles else {}
        self._transport = transport

    def _http(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=self._transport)

    async def _get(self, path: str, *, timeout: float, params: dict | None = None) -> httpx.Response:
        async with self._http() as c:
            r = await c.get(f"{self._base}{path}", headers=self._headers, params=params, timeout=timeout)
            _lever_pour_statut(r)
            return r

    async def _get_json(self, path: str, *, timeout: float = TIMEOUT_COURT, params: dict | None = None):
        return (await self._get(path, timeout=timeout, params=params)).json()

    async def _get_bytes(self, path: str, *, timeout: float = TIMEOUT_EXPORT, params: dict | None = None) -> bytes:
        return (await self._get(path, timeout=timeout, params=params)).content

    async def _post_json(self, path: str, *, json: dict, timeout: float = TIMEOUT_COURT):
        async with self._http() as c:
            r = await c.post(f"{self._base}{path}", json=json, headers=self._headers, timeout=timeout)
            _lever_pour_statut(r)
            return r.json()

    async def list_tables(self) -> list[str]:
        data = await self._get_json("/")
        return data.get("available_tables", [])

    async def get_table_info(self, table: str) -> dict:
        return await self._get_json(f"/flux/{table}/info")

    async def get_flux_connus(self) -> list[str]:
        """Flux connus (clés de flux.yaml), source unique du sous-menu d'ingestion (#535)."""
        return await self._get_json("/ingestion/flux")

    async def run_ingestion(self, mode: str) -> IngestionJobResponse:
        return IngestionJobResponse.model_validate(await self._post_json("/ingestion/run", json={"mode": mode}))

    async def get_job(self, job_id: str) -> IngestionJobResponse:
        return IngestionJobResponse.model_validate(await self._get_json(f"/ingestion/jobs/{job_id}"))

    async def get_jobs(self, limit: int = 5) -> list[IngestionJobResponse]:
        return _JOBS.validate_python(await self._get_json("/ingestion/jobs", params={"limit": limit}))

    async def get_entrees_xlsx(self) -> bytes:
        return await self._get_bytes("/flux/c15/entrees.xlsx")

    async def get_sorties_xlsx(self) -> bytes:
        return await self._get_bytes("/flux/c15/sorties.xlsx")

    async def get_perimetre_pdls_csv(self) -> bytes:
        return await self._get_bytes("/perimetre/pdls.csv")

    async def get_affaires_ouvertes(self, *, inclure_ame: bool = False) -> list[AffaireOuverte]:
        """Affaires SGE non soldées (X12/X13) — cockpit read-only, #276."""
        params = {"inclure_ame": "true"} if inclure_ame else None
        data = await self._get_json("/perimetre/affaires", params=params)
        return AffairesOuvertesResponse.model_validate(data).affaires

    async def get_xlsx(self, table: str) -> bytes:
        return await self._get_bytes(f"/flux/{table}.xlsx")

    async def get_accise_xlsx(self, trimestre: str | None = None) -> bytes:
        params = {"trimestre": trimestre} if trimestre else None
        return await self._get_bytes("/taxes/accise/rapport.xlsx", params=params, timeout=TIMEOUT_LOURD)

    async def get_cta_xlsx(self, trimestre: str | None = None) -> bytes:
        """Déclaration CTA parc entier, sans Odoo (#746, ADR-0058) — trimestres terminés seulement."""
        params = {"trimestre": trimestre} if trimestre else None
        return await self._get_bytes("/taxes/cta/declaration.xlsx", params=params, timeout=TIMEOUT_LOURD)

    async def get_millesimes(self) -> list[MillesimeResponse]:
        """Millésimes des taux régulés (TURPE, Accise, CTA) — #185, ADR-0024."""
        return _MILLESIMES.validate_python(await self._get_json("/taxes/millesimes"))

    async def get_sante(self, sujet: str | None = None) -> dict:
        """Signalements (`GET /sante`, ADR-0060). Sans `sujet`, l'API recalcule le contexte du mois,
        d'où le budget lourd ; `exploitation`/`referentiel` sont rendus sans calcul."""
        params = {"sujet": sujet} if sujet else None
        return await self._get_json("/sante", params=params, timeout=TIMEOUT_LOURD)

    async def get_provision_estimation(self, pdl: str) -> RapportProvision:
        """Estimation de provision d'un lissé (cold-start R67, en kWh) — #487, ADR-0048."""
        return RapportProvision.model_validate(await self._get_json("/provision/estimation", params={"pdl": pdl}))

    async def get_facturation_documents_xlsx(self, mois: str | None = None) -> bytes:
        """Livrable XLSX multi-onglets des documents de campagne facturation (cf. #78)."""
        params = {"mois": mois} if mois else None
        return await self._get_bytes("/facturation/documents.xlsx", params=params, timeout=TIMEOUT_LOURD)

    async def check_facturation_odoo(self) -> CheckOdooResult:
        return CheckOdooResult.model_validate(await self._get_json("/facturation/check/odoo", timeout=TIMEOUT_LOURD))

    async def get_check_odoo_xlsx(self) -> bytes:
        """Détail complet du check Odoo en XLSX multi-onglets (issue #150)."""
        return await self._get_bytes("/facturation/check/odoo.xlsx", timeout=TIMEOUT_LOURD)
