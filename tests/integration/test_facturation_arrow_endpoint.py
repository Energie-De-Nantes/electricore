"""Tests d'intégration des endpoints `/facturation/*` (issue #64).

Endpoints : `rapport.xlsx` (facturiste), `detail.xlsx` + `detail.arrow` (technique),
`documents.xlsx` (campagne, #78), `check/odoo.xlsx` (détail du check, #150).
"""

import io
import zipfile
from contextlib import contextmanager

import polars as pl
import pytest
from fastapi.testclient import TestClient
from polars.testing import assert_frame_equal

from electricore.api.config import settings
from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.integrations.odoo import ResultatVerification

ARROW_IPC = "application/vnd.apache.arrow.stream"
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


@pytest.fixture(autouse=True)
def _mock_odoo_configured(monkeypatch):
    """Force `settings.is_odoo_configured` à True (sinon les endpoints renvoient 501 en CI)."""
    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {})


@pytest.fixture
def _mock_odoo_reader(monkeypatch):
    """Court-circuite `OdooReader` au sein du décorateur `@with_odoo` (#67)."""

    @contextmanager
    def _fake_reader(config):
        yield None

    monkeypatch.setattr("electricore.integrations.odoo.decorators.OdooReader", _fake_reader)


@pytest.fixture
def lignes_rapprochees_attendues() -> pl.DataFrame:
    """Petit DataFrame qui mime la sortie de `facturation_du_mois`."""
    return pl.DataFrame(
        {
            "invoice_line_ids": [101, 102],
            "x_pdl": ["12345678901234", "12345678905678"],
            "x_lisse": [False, True],
            "name_account_move": ["INV/2025/0001", "INV/2025/0002"],
            "name_product_category": ["HP", "Base"],
            "name_product_product": ["Énergie HP", "Énergie Base"],
            "quantity": [100.0, 50.0],
            "quantite_enedis": [123.45, None],
            "memo_puissance": ["", ""],
        }
    )


# =============================================================================
# /facturation/detail.arrow
# =============================================================================


def test_detail_arrow_retourne_arrow_ipc_stream(monkeypatch, _mock_odoo_reader, lignes_rapprochees_attendues):
    """L'endpoint sert le DataFrame brut en Arrow IPC."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.facturation.facturation_du_mois",
        lambda odoo, mois=None: lignes_rapprochees_attendues,
    )
    try:
        response = TestClient(app).get("/facturation/detail.arrow")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"] == ARROW_IPC

    df = pl.read_ipc_stream(io.BytesIO(response.content))
    assert_frame_equal(df, lignes_rapprochees_attendues)


def test_detail_arrow_refuse_sans_api_key():
    response = TestClient(app).get("/facturation/detail.arrow")
    assert response.status_code == 401


def test_detail_arrow_propage_mois(monkeypatch, _mock_odoo_reader, lignes_rapprochees_attendues):
    """Le query param `mois` est transmis à `facturation_du_mois`."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    appels: list[str | None] = []

    def fake_calculer(odoo, mois: str | None = None) -> pl.DataFrame:
        appels.append(mois)
        return lignes_rapprochees_attendues

    monkeypatch.setattr(
        "electricore.api.routers.facturation.facturation_du_mois",
        fake_calculer,
    )
    try:
        response = TestClient(app).get("/facturation/detail.arrow", params={"mois": "2025-03-01"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert appels == ["2025-03-01"]


# =============================================================================
# /facturation/detail.xlsx
# =============================================================================


def test_detail_xlsx_retourne_xlsx_mono_onglet(monkeypatch, _mock_odoo_reader, lignes_rapprochees_attendues):
    """L'endpoint sert les lignes brutes en XLSX mono-onglet."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.facturation.facturation_du_mois",
        lambda odoo, mois=None: lignes_rapprochees_attendues,
    )
    try:
        response = TestClient(app).get("/facturation/detail.xlsx")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith(XLSX_MIME)
    assert "attachment" in response.headers.get("content-disposition", "")


# =============================================================================
# /facturation/rapport.xlsx
# =============================================================================


@pytest.fixture
def fake_rapport_facturation(lignes_rapprochees_attendues):
    """`RapportFacturation` synthétique pour la sérialisation XLSX."""
    from electricore.core.builds.rapport_facturation import RapportFacturation

    return RapportFacturation(
        resume=pl.DataFrame(
            {
                "mois": ["2025-03-01"],
                "nb_pdl": [2],
                "total_a_facturer": [2],
                "total_a_supprimer": [0],
            }
        ),
        lignes=lignes_rapprochees_attendues,
        changements_puissance=lignes_rapprochees_attendues.head(0),
    )


def test_rapport_xlsx_retourne_xlsx_multi_onglets(monkeypatch, _mock_odoo_reader, fake_rapport_facturation):
    """L'endpoint sert le rapport multi-onglets (Résumé / Lignes / Changements puissance)."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.facturation.rapport_facturation",
        lambda odoo, mois=None: fake_rapport_facturation,
    )
    try:
        response = TestClient(app).get("/facturation/rapport.xlsx")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith(XLSX_MIME)
    assert "attachment" in response.headers.get("content-disposition", "")


def test_rapport_xlsx_propage_mois(monkeypatch, _mock_odoo_reader, fake_rapport_facturation):
    """Le query param `mois` est propagé jusqu'à `rapport_facturation`."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    appels: list[str | None] = []

    def _capture(odoo, mois=None):
        appels.append(mois)
        return fake_rapport_facturation

    monkeypatch.setattr("electricore.api.routers.facturation.rapport_facturation", _capture)
    try:
        response = TestClient(app).get("/facturation/rapport.xlsx", params={"mois": "2025-04-01"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert appels == ["2025-04-01"]


def test_anciens_endpoints_facturation_404(_mock_odoo_reader):
    """Les anciens paths `/facturation/xlsx` et `/facturation/arrow` sont supprimés."""
    for path in ("/facturation/xlsx", "/facturation/arrow"):
        response = TestClient(app).get(path)
        assert response.status_code == 404, f"{path} devrait être 404"


# =============================================================================
# /facturation/documents.xlsx — livrable XLSX multi-onglets (issue #78)
# =============================================================================


@pytest.fixture
def documents_facturation_attendus(lignes_rapprochees_attendues) -> tuple[dict[str, pl.DataFrame], str]:
    """Documents synthétiques retournés par `documents_facturation_du_mois` (clés FR éditoriales)."""
    return (
        {
            "F15 complet": lignes_rapprochees_attendues.head(0),
            "F15 prestations": lignes_rapprochees_attendues.head(0),
            "C15 complet": lignes_rapprochees_attendues.head(0),
            "C15 sorties": lignes_rapprochees_attendues.head(0),
            "Réconciliation": lignes_rapprochees_attendues,
            "Changements puissance": lignes_rapprochees_attendues.head(0),
        },
        "2025-03",
    )


def test_documents_xlsx_retourne_xlsx_multi_onglets(monkeypatch, _mock_odoo_reader, documents_facturation_attendus):
    """L'endpoint sert un XLSX multi-onglets (6 onglets FR), filename suffixé par `mois`."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.facturation.documents_facturation_du_mois",
        lambda odoo, mois=None: documents_facturation_attendus,
    )
    try:
        response = TestClient(app).get("/facturation/documents.xlsx", params={"mois": "2025-03-01"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith(XLSX_MIME)
    assert "attachment" in response.headers.get("content-disposition", "")
    assert "2025-03-01" in response.headers["content-disposition"]


def test_documents_xlsx_propage_mois(monkeypatch, _mock_odoo_reader, documents_facturation_attendus):
    """Le query param `mois` est propagé jusqu'à `documents_facturation_du_mois`."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    appels: list[str | None] = []

    def _capture(odoo, mois=None):
        appels.append(mois)
        return documents_facturation_attendus

    monkeypatch.setattr("electricore.api.routers.facturation.documents_facturation_du_mois", _capture)
    try:
        response = TestClient(app).get("/facturation/documents.xlsx", params={"mois": "2025-03-01"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert appels == ["2025-03-01"]


def test_ancien_endpoint_documents_zip_404():
    """L'ancien path `/facturation/documents` (ZIP) est supprimé."""
    response = TestClient(app).get("/facturation/documents")
    assert response.status_code == 404


# =============================================================================
# /facturation/check/odoo.xlsx — détail du check pré-facturation (issue #150)
# =============================================================================


@pytest.fixture
def resultat_check_odoo() -> ResultatVerification:
    """Résultat synthétique de `verifier` avec une anomalie RSC."""
    return ResultatVerification(
        rsc_manquante=pl.DataFrame({"sale_order_id": [1], "name": ["S00042"], "x_pdl": ["14000000000000"]}),
        cfne_manquante=pl.DataFrame(schema={"sale_order_id": pl.Int64, "name": pl.Utf8, "x_pdl": pl.Utf8}),
        invoicing_state_counts=pl.DataFrame({"state": ["up_to_date"], "n": [12]}),
        factures_draft=pl.DataFrame(schema={"account_move_id": pl.Int64, "name": pl.Utf8}),
        lisses_quantite_1=pl.DataFrame(
            schema={"sale_order_id": pl.Int64, "name": pl.Utf8, "categ_names": pl.List(pl.Utf8)}
        ),
    )


@pytest.fixture
def _mock_check_service(monkeypatch, resultat_check_odoo):
    """Court-circuite l'I/O Odoo du service check : le chemin feuilles → xlsx reste réel (#173)."""

    @contextmanager
    def _fake_reader(config):
        yield None

    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {"url": "https://odoo.example"})
    monkeypatch.setattr("electricore.api.services.check_facturation_service.OdooReader", _fake_reader)
    monkeypatch.setattr("electricore.api.services.check_facturation_service.verifier", lambda odoo: resultat_check_odoo)


def test_check_odoo_xlsx_retourne_le_detail_en_xlsx(_mock_check_service):
    """L'endpoint sert le détail complet du check Odoo en XLSX multi-onglets."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    try:
        response = TestClient(app).get("/facturation/check/odoo.xlsx")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith(XLSX_MIME)
    assert "check_odoo.xlsx" in response.headers.get("content-disposition", "")

    with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
        workbook_xml = zf.read("xl/workbook.xml").decode()
    for onglet in ("RSC manquant", "CFNE manquant", "Factures draft", "Lissés qty=1", "Invoicing state"):
        assert onglet in workbook_xml, f"forme stable (#173) : l'onglet {onglet} doit exister même vide"


def test_check_odoo_xlsx_refuse_sans_api_key():
    response = TestClient(app).get("/facturation/check/odoo.xlsx")
    assert response.status_code == 401


# =============================================================================
# /facturation/check/odoo — contrat de wire interne CheckOdooResult (#642, PRD #552)
# =============================================================================


@pytest.fixture
def resultat_check_tous_blocs() -> ResultatVerification:
    """Une anomalie par bloc, aux colonnes réelles de `verifier` (#642)."""
    return ResultatVerification(
        rsc_manquante=pl.DataFrame({"sale_order_id": [1], "name": ["S00001"], "x_pdl": ["00000000000001"]}),
        cfne_manquante=pl.DataFrame({"sale_order_id": [2], "name": ["S00002"], "x_pdl": ["00000000000002"]}),
        invoicing_state_counts=pl.DataFrame(
            {"state": ["(non défini)", "up_to_date"], "n": [1, 3]}, schema_overrides={"n": pl.UInt32}
        ),
        factures_draft=pl.DataFrame(
            {"sale_order_id": [3], "name": ["S00003"], "account_move_id": [30], "name_account_move": ["INV/0003"]}
        ),
        lisses_quantite_1=pl.DataFrame(
            {"sale_order_id": [4], "name": ["S00004"], "categ_names": [["HC", "HP"]]},
            schema_overrides={"categ_names": pl.List(pl.Utf8)},
        ),
        brouillons_hors_ancre=pl.DataFrame(
            {
                "sale_order_id": [5],
                "name": ["S00005"],
                "account_move_id": [50],
                "name_account_move": ["INV/0005"],
                "invoice_date": [None],
            },
            schema_overrides={"invoice_date": pl.Utf8},
        ),
    )


def test_check_odoo_la_sortie_reelle_du_service_valide_contre_le_modele(monkeypatch, resultat_check_tous_blocs):
    """La sortie réelle de `verifier_odoo` valide contre `CheckOdooResult`, enforcé
    par `response_model` sur la route : les colonnes du wire sont épinglées."""
    from electricore.api.models import CheckOdooResult
    from electricore.api.services.check_facturation_service import verifier_odoo

    @contextmanager
    def _fake_reader(config):
        yield None

    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {"url": "https://odoo.example"})
    monkeypatch.setattr(type(settings), "is_odoo_configured", property(lambda self: True))
    monkeypatch.setattr("electricore.api.services.check_facturation_service.OdooReader", _fake_reader)
    monkeypatch.setattr(
        "electricore.api.services.check_facturation_service.verifier", lambda odoo: resultat_check_tous_blocs
    )

    resultat = CheckOdooResult.model_validate(verifier_odoo())
    assert resultat.lisses_quantite_1[0].categ_names == ["HC", "HP"]
    assert resultat.brouillons_hors_ancre[0].invoice_date is None
    assert resultat.invoicing_state_counts == {"(non défini)": 1, "up_to_date": 3}

    route = next(r for r in app.routes if getattr(r, "path", None) == "/facturation/check/odoo")
    assert route.response_model is CheckOdooResult

    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    try:
        response = TestClient(app).get("/facturation/check/odoo")
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 200
    assert CheckOdooResult.model_validate(response.json()) == resultat
    assert set(response.json()["factures_draft"][0]) == {"name", "name_account_move", "url"}, (
        "seules les colonnes épinglées traversent le wire"
    )
