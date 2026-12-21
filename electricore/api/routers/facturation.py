"""Router des endpoints facturation : rapprochement Odoo ↔ Enedis (issue #82)."""

import asyncio
import logging

from fastapi import APIRouter, Depends, HTTPException, Query

from electricore.api.config import settings
from electricore.api.decorators import ARROW_MEDIA_TYPE, XLSX_MEDIA_TYPE, binary_endpoint
from electricore.api.models import CheckOdooResult
from electricore.api.security import get_current_api_key
from electricore.api.serializers import arrow_stream, xlsx_multi_sheet
from electricore.api.services.check_facturation_service import check_odoo_xlsx, verifier_odoo
from electricore.api.services.facturation_service import (
    documents_facturation_du_mois,
    facturation_du_mois,
    rapport_facturation,
)
from electricore.core.builds.rapport_facturation import feuilles_rapport_facturation
from electricore.integrations.odoo.decorators import with_odoo

logger = logging.getLogger(__name__)

# Pas de tag par défaut sur le router : les 6 endpoints ci-dessous sont tous
# `legacy` (couplés au vieil Odoo, #584) — le tag est posé route par route plutôt
# qu'hérité, pour ne pas les faire apparaître aussi sous `facturation` (réservé
# à la famille ERP-tire dans d'autres routers : meta_periodes, chronologie…).
router = APIRouter()


@binary_endpoint(
    router,
    "/facturation/rapport.xlsx",
    media_type=XLSX_MEDIA_TYPE,
    filename="facturation_rapport{mois}.xlsx",
    requires_odoo=True,
    tags=["legacy"],
)
@with_odoo
def export_facturation_rapport_xlsx(
    odoo,
    mois: str | None = Query(
        default=None,
        examples=["2025-01-01"],
        description="Mois au format YYYY-MM-DD (défaut : dernier mois disponible dans les données)",
    ),
) -> bytes:
    """Livrable facturiste : 3 onglets (Résumé / Lignes / Changements puissance)."""
    return xlsx_multi_sheet(feuilles_rapport_facturation(rapport_facturation(odoo, mois)))


@binary_endpoint(
    router,
    "/facturation/detail.xlsx",
    media_type=XLSX_MEDIA_TYPE,
    filename="facturation_detail{mois}.xlsx",
    requires_odoo=True,
    tags=["legacy"],
)
@with_odoo
def export_facturation_detail_xlsx(
    odoo,
    mois: str | None = Query(
        default=None,
        examples=["2025-01-01"],
        description="Mois au format YYYY-MM-DD (défaut : dernier mois disponible dans les données)",
    ),
) -> bytes:
    """Lignes brutes du rapprochement Odoo↔Enedis en XLSX mono-onglet (cas technique)."""
    return xlsx_multi_sheet({"Détail": facturation_du_mois(odoo, mois)})


@binary_endpoint(router, "/facturation/detail.arrow", media_type=ARROW_MEDIA_TYPE, requires_odoo=True, tags=["legacy"])
@with_odoo
def export_facturation_detail_arrow(
    odoo,
    mois: str | None = Query(
        default=None,
        examples=["2025-01-01"],
        description="Mois au format YYYY-MM-DD (défaut : dernier mois disponible dans les données)",
    ),
) -> bytes:
    """Lignes brutes du rapprochement Odoo↔Enedis en Arrow IPC stream (cas technique)."""
    return arrow_stream(facturation_du_mois(odoo, mois))


@router.get("/facturation/check/odoo", tags=["legacy"], response_model=CheckOdooResult)
async def check_facturation_odoo(api_key: str = Depends(get_current_api_key)):
    """
    Vérifications pré-facturation côté Odoo.

    **Authentification requise. Nécessite Odoo configuré.**

    Pour tous les sale.order énergie (`x_pdl` renseigné) avec state='sale', retourne :
    - `rsc_manquante` : liste des sale.order sans `x_ref_situation_contractuelle`
    - `cfne_manquante` : liste des sale.order sans `x_date_cfne`
    - `invoicing_state_counts` : répartition des `x_invoicing_state`
    - `factures_draft` : factures encore en draft (anomalie après campagne)
    - `lisses_quantite_1` : contrats lissés avec une ligne Base/HP/HC à quantité 1
    - `brouillons_hors_ancre` : brouillons datés hors de l'ancre courante ou
      sans date (check pré-campagne, #564, ADR-0055)

    Chaque entrée contient un lien direct vers l'enregistrement Odoo (champ `url`).
    Forme : `CheckOdooResult` (contrat de wire interne du bot, #642) — seules les
    colonnes déclarées traversent le wire.
    """
    if not settings.is_odoo_configured:
        raise HTTPException(
            501,
            "Odoo non configuré. Définissez ODOO__URL/DB/USERNAME/PASSWORD.",
        )
    try:
        result = await asyncio.get_event_loop().run_in_executor(None, verifier_odoo)
    except Exception as e:
        logger.exception("Erreur facturation/check/odoo")
        raise HTTPException(503, f"Erreur lors de la vérification Odoo : {e}")
    return result


@binary_endpoint(
    router,
    "/facturation/check/odoo.xlsx",
    media_type=XLSX_MEDIA_TYPE,
    filename="check_odoo.xlsx",
    requires_odoo=True,
    tags=["legacy"],
)
def export_check_odoo_xlsx() -> bytes:
    """Détail complet des vérifications pré-facturation Odoo en XLSX multi-onglets.

    Même contrôle que `/facturation/check/odoo`, sérialisé pour le cas où les
    anomalies dépassent ce qu'un message texte peut lister (issue #150).
    Forme stable : 5 onglets, vides quand rien à signaler (issue #173).
    """
    return check_odoo_xlsx()


@binary_endpoint(
    router,
    "/facturation/documents.xlsx",
    media_type=XLSX_MEDIA_TYPE,
    filename="facturation{mois}.xlsx",
    requires_odoo=True,
    tags=["legacy"],
)
@with_odoo
def export_facturation_documents(
    odoo,
    mois: str | None = Query(
        default=None,
        examples=["2025-01-01"],
        description="Mois au format YYYY-MM-DD (défaut : dernier mois disponible dans les données)",
    ),
) -> bytes:
    """Livrable XLSX multi-onglets de tous les documents utiles pour la facturation (cf. #78).

    Onglets :

    - **F15 complet** : flux F15 du mois
    - **F15 prestations** : F15 filtré sur les prestations (unite = 'UNITE')
    - **C15 complet** : flux C15 du mois
    - **C15 sorties** : C15 filtré sur les sorties (RES + CFNS)
    - **Réconciliation** : réconciliation Odoo ↔ Enedis
    - **Changements puissance** : lignes avec changement de puissance
    """
    documents, _suffix = documents_facturation_du_mois(odoo, mois)
    return xlsx_multi_sheet(documents)
