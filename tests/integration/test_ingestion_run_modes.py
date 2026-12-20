"""Tests du contrat de modes de `POST /ingestion/run` (#152).

L'API accepte les modes réels du runner (`test`, `all`, `rebuild`, `resync`,
liste de flux) — pas seulement l'enum historique. Le pipeline subprocess est
court-circuité : on teste le contrat HTTP, pas l'ingestion.
"""

import pytest
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.api.services import ingestion_service


@pytest.fixture(autouse=True)
def _pipeline_courtcircuite(monkeypatch):
    """Aucun subprocess : le job passe directement à `completed`."""

    def _fake_run(job):
        job.status = ingestion_service.StatutIngestion.completed

    monkeypatch.setattr(ingestion_service, "_run_pipeline", _fake_run)
    monkeypatch.setattr(ingestion_service, "is_running", lambda: False)
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    yield
    app.dependency_overrides.clear()


@pytest.mark.parametrize(
    "mode",
    [
        "test",
        "all",
        "rebuild",
        "resync",
        "r151",
        "c15",
        "r64",
        "r67",
        "c12",
        "r17",
        "affaires",
        "r151 c15",
        "r151 r67",
        "R151 C15",
    ],
)
def test_run_accepte_les_modes_reels(mode):
    response = TestClient(app).post("/ingestion/run", json={"mode": mode})
    assert response.status_code == 202, response.text


@pytest.mark.parametrize("mode", ["bogus", "", "r151 bogus", "drop tables"])
def test_run_refuse_les_modes_inconnus(mode):
    response = TestClient(app).post("/ingestion/run", json={"mode": mode})
    assert response.status_code == 422


def test_run_normalise_le_mode_dans_le_job():
    """La liste de flux est normalisée (minuscules, espaces simples) pour le runner."""
    response = TestClient(app).post("/ingestion/run", json={"mode": "  R151   c15 "})
    assert response.status_code == 202
    assert response.json()["mode"] == "r151 c15"


@pytest.mark.parametrize("chemin", ["/etl/run", "/etl/jobs", "/etl/jobs/abc"])
def test_anciens_chemins_etl_repondent_404(chemin):
    """Les alias de transition /etl/* sont retirés (#193) — plus aucune route."""
    client = TestClient(app)
    response = client.post(chemin, json={"mode": "test"}) if chemin == "/etl/run" else client.get(chemin)
    assert response.status_code == 404


def test_get_flux_retourne_les_flux_connus_y_compris_c12_et_affaires():
    """#535 : le menu bot dérive de cet endpoint — la liste doit inclure c12/affaires
    (dérive historique : ingérables en CLI mais absents d'API/bot)."""
    response = TestClient(app).get("/ingestion/flux")
    assert response.status_code == 200
    assert set(response.json()) == set(ingestion_service.FLUX_CONNUS)
    assert "c12" in response.json()
    assert "affaires" in response.json()
