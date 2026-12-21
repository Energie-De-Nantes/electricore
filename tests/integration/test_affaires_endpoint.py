"""Endpoint cockpit des affaires SGE ouvertes (`GET /perimetre/affaires`, #276).

Suivi opérationnel read-only : la vue « affaires non soldées + ancienneté » se calcule
à la lecture (rollup `affaires_ouvertes`). Comme les autres endpoints data, on
monkeypatche le seam de chargement `_load_affaires_df` pour court-circuiter l'IO DuckDB.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.models import AffairesOuvertesResponse
from electricore.api.security import get_current_api_key

PARIS = ZoneInfo("Europe/Paris")


@pytest.fixture
def client():
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _jalons() -> pl.DataFrame:
    """Jalons bruts (grain flux_affaires) : une affaire CFN en cours, une AME en cours,
    une CFN terminée, une réclamation en cours (prestation absente, #762)."""

    def row(aid, num, etat, statut, prestation, est_reclamation=False):
        return {
            "affaire_id": aid,
            "origine": "initiee",
            "prestation": prestation,
            "prestation_libelle": prestation,
            "statut": statut,
            "pdl": "99000000000017",
            "segment": "C5",
            "jalon_num": num,
            "affaire_jalon_id": f"{aid}#{num}",
            "jalon_date_heure": datetime(2024, 11, 20 + num, 9, tzinfo=PARIS),
            "affaire_etat": etat,
            "affaire_etat_libelle": etat,
            "est_reclamation": est_reclamation,
        }

    return pl.DataFrame(
        [
            row("CFN1", 1, "DMTR", "COURS", "CFN"),
            row("CFN1", 2, "INPL", "COURS", "CFN"),
            row("AME1", 1, "DMTR", "COURS", "AME"),
            row("OLD1", 1, "CPRE", "TERMN", "MES"),
            row("REC1", 1, "DMTR", "COURS", None, est_reclamation=True),
        ]
    )


def test_perimetre_affaires_liste_les_non_soldees_hors_ame(client, monkeypatch):
    """`GET /perimetre/affaires` rend les affaires en cours (hors AME) avec dernier état."""
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: _jalons())

    response = client.get("/perimetre/affaires")

    assert response.status_code == 200
    affaires = response.json()["affaires"]
    ids = sorted(a["affaire_id"] for a in affaires)
    assert ids == ["CFN1", "REC1"]  # AME exclu, TERMN exclu
    cfn = next(a for a in affaires if a["affaire_id"] == "CFN1")
    assert cfn["dernier_etat"] == "INPL"
    assert isinstance(cfn["anciennete_jours"], int)


def test_perimetre_affaires_inclure_ame(client, monkeypatch):
    """`?inclure_ame=true` réintègre les souscriptions de flux (AME)."""
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: _jalons())

    response = client.get("/perimetre/affaires", params={"inclure_ame": "true"})

    assert response.status_code == 200
    ids = {a["affaire_id"] for a in response.json()["affaires"]}
    assert ids == {"CFN1", "AME1", "REC1"}


def test_perimetre_affaires_expose_les_reclamations(client, monkeypatch):
    """Une réclamation (prestation absente) ressort avec `est_reclamation: true` (#762),
    champ que le bot lit pour l'étiqueter."""
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: _jalons())

    response = client.get("/perimetre/affaires")

    assert response.status_code == 200
    par_id = {a["affaire_id"]: a for a in response.json()["affaires"]}
    assert par_id["REC1"]["est_reclamation"] is True
    assert par_id["REC1"]["prestation"] is None
    assert par_id["CFN1"]["est_reclamation"] is False


def test_perimetre_affaires_valide_contre_le_contrat_de_wire(client, monkeypatch):
    """La sortie réelle de la route valide contre son `response_model` (#641, PRD #552) :
    un renommage de champ côté service casse ici, pas dans le chat du bot."""
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: _jalons())

    response = client.get("/perimetre/affaires", params={"inclure_ame": "true"})

    assert response.status_code == 200
    contrat = AffairesOuvertesResponse.model_validate(response.json())
    assert {a.affaire_id for a in contrat.affaires} == {"CFN1", "AME1", "REC1"}


def test_perimetre_affaires_filtre_origine(client, monkeypatch):
    """`?origine=recue` ne garde que les affaires reçues (X13) — aucune dans le jeu."""
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: _jalons())

    response = client.get("/perimetre/affaires", params={"origine": "recue"})

    assert response.status_code == 200
    assert response.json() == {"affaires": []}


def test_perimetre_affaires_exige_la_cle_api():
    """Sans `X-API-Key`, l'endpoint est refusé (401)."""
    assert TestClient(app).get("/perimetre/affaires").status_code == 401
