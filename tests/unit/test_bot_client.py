"""Tests du client HTTP du bot (`electricore/bot/client.py`).

Boucle complète contre l'app FastAPI réelle via `httpx.ASGITransport` : le bot
reste pur client HTTP (cf. tests/architecture/test_bot_topology.py), on vérifie
ici qu'il obtient bien ses livrables par l'API et non par import direct (#150).
"""

import asyncio
from contextlib import contextmanager

import httpx
import polars as pl
import pytest

from electricore.api.config import settings
from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.bot.client import APIError, ElectriCoreClient
from electricore.integrations.odoo import ResultatVerification


@pytest.fixture(autouse=True)
def _mock_odoo_configured(monkeypatch):
    """Force `settings.is_odoo_configured` à True (sinon les endpoints renvoient 501 en CI)."""
    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {})


def test_get_check_odoo_xlsx_obtient_le_detail_via_l_api(monkeypatch):
    """Le client bot récupère le XLSX du check Odoo par l'endpoint dédié."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"

    @contextmanager
    def _fake_reader(config):
        yield None

    resultat = ResultatVerification(
        rsc_manquante=pl.DataFrame({"sale_order_id": [1], "name": ["S00042"], "x_pdl": ["14000000000000"]}),
        cfne_manquante=pl.DataFrame(schema={"sale_order_id": pl.Int64, "name": pl.Utf8, "x_pdl": pl.Utf8}),
        invoicing_state_counts=pl.DataFrame({"state": ["up_to_date"], "n": [12]}),
        factures_draft=pl.DataFrame(schema={"account_move_id": pl.Int64, "name": pl.Utf8}),
        lisses_quantite_1=pl.DataFrame(
            schema={"sale_order_id": pl.Int64, "name": pl.Utf8, "categ_names": pl.List(pl.Utf8)}
        ),
    )
    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {"url": "https://odoo.example"})
    monkeypatch.setattr("electricore.api.services.check_facturation_service.OdooReader", _fake_reader)
    monkeypatch.setattr("electricore.api.services.check_facturation_service.verifier", lambda odoo: resultat)
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    try:
        xlsx_bytes = asyncio.run(bot_client.get_check_odoo_xlsx())
    finally:
        app.dependency_overrides.clear()

    assert xlsx_bytes[:4] == b"PK\x03\x04", "XLSX = container ZIP, doit commencer par PK\\x03\\x04"


def test_check_facturation_odoo_retourne_un_resultat_type(monkeypatch):
    """Le client parse `GET /facturation/check/odoo` au travers de `CheckOdooResult` (#642)."""
    from electricore.api.models import CheckOdooResult

    @contextmanager
    def _fake_reader(config):
        yield None

    resultat = ResultatVerification(
        rsc_manquante=pl.DataFrame({"sale_order_id": [1], "name": ["S00042"], "x_pdl": ["14000000000000"]}),
        cfne_manquante=pl.DataFrame({"sale_order_id": [2], "name": ["S00043"], "x_pdl": ["14000000000001"]}),
        invoicing_state_counts=pl.DataFrame({"state": ["up_to_date"], "n": [12]}),
        factures_draft=pl.DataFrame({"account_move_id": [3], "name": ["S00044"], "name_account_move": ["F/0001"]}),
        lisses_quantite_1=pl.DataFrame({"sale_order_id": [4], "name": ["S00045"], "categ_names": [["Base", "HP"]]}),
        brouillons_hors_ancre=pl.DataFrame(
            {"account_move_id": [5], "name": ["S00046"], "name_account_move": ["F/0002"], "invoice_date": [None]},
            schema_overrides={"invoice_date": pl.Utf8},
        ),
    )
    monkeypatch.setattr(type(settings), "get_odoo_config", lambda self: {"url": "https://odoo.example"})
    monkeypatch.setattr("electricore.api.services.check_facturation_service.OdooReader", _fake_reader)
    monkeypatch.setattr("electricore.api.services.check_facturation_service.verifier", lambda odoo: resultat)

    check = _round_trip(lambda c: c.check_facturation_odoo())

    assert isinstance(check, CheckOdooResult)
    assert check.lisses_quantite_1[0].categ_names == ["Base", "HP"]
    assert check.brouillons_hors_ancre[0].invoice_date is None
    assert check.invoicing_state_counts == {"up_to_date": 12}


def test_get_flux_connus_obtient_la_liste_via_l_api():
    """Le sous-menu bot dérive de GET /ingestion/flux (#535), y compris c12/affaires."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    try:
        flux = asyncio.run(bot_client.get_flux_connus())
    finally:
        app.dependency_overrides.clear()

    assert "c12" in flux
    assert "affaires" in flux


def test_get_affaires_ouvertes_parse_le_contrat_de_wire(monkeypatch):
    """Le client bot rend des `AffaireOuverte` typées, parsées au travers du modèle que la
    route enforce (#641, PRD #552)."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from electricore.api.models import AffaireOuverte

    jalons = pl.DataFrame(
        {
            "affaire_id": ["CFN1"],
            "origine": ["initiee"],
            "prestation": ["CFN"],
            "prestation_libelle": ["Changement de fournisseur"],
            "statut": ["COURS"],
            "pdl": ["99000000000017"],
            "segment": ["C5"],
            "jalon_num": [1],
            "jalon_date_heure": [datetime(2024, 11, 20, 9, tzinfo=ZoneInfo("Europe/Paris"))],
            "affaire_etat": ["INPL"],
            "affaire_etat_libelle": ["Intervention planifiée"],
            "est_reclamation": [False],
        }
    )
    monkeypatch.setattr("electricore.api.routers.affaires._load_affaires_df", lambda **kw: jalons)
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    try:
        affaires = asyncio.run(bot_client.get_affaires_ouvertes())
    finally:
        app.dependency_overrides.clear()

    assert [type(a) for a in affaires] == [AffaireOuverte]
    assert affaires[0].dernier_etat_libelle == "Intervention planifiée"


def test_erreur_http_expose_le_detail_api():
    """En cas d'erreur HTTP, l'opérateur lit le `detail` renvoyé par l'API —
    pas la ligne de statut httpx brute (incident du 503 cryptique, #171)."""

    def _repond_503(request):
        return httpx.Response(503, json={"detail": "Ingestion en cours — réessaie dans quelques minutes."})

    bot_client = ElectriCoreClient(transport=httpx.MockTransport(_repond_503))

    with pytest.raises(APIError) as excinfo:
        asyncio.run(bot_client.get_table_info("c15"))

    assert "Ingestion en cours" in str(excinfo.value)
    assert excinfo.value.status_code == 503


def test_erreur_http_sans_detail_json_garde_la_ligne_de_statut():
    """Corps non-JSON (proxy, page HTML…) → repli sur le message httpx,
    qui identifie au moins le statut et l'URL."""

    def _repond_502(request):
        return httpx.Response(502, text="<html>Bad Gateway</html>")

    bot_client = ElectriCoreClient(transport=httpx.MockTransport(_repond_502))

    with pytest.raises(APIError) as excinfo:
        asyncio.run(bot_client.get_table_info("c15"))

    assert "502" in str(excinfo.value)


def test_verrou_duckdb_affiche_ingestion_en_cours_dans_le_chat(monkeypatch):
    """Scénario de l'incident #171, de bout en bout : base verrouillée par
    l'ingestion → l'opérateur lit « Ingestion en cours », pas un 503 cryptique."""
    from electricore.bot.livraison import envoyer_document
    from electricore.core.loaders.duckdb import DuckDBLockError
    from tests.unit.telegram_fakes import FakeBot

    def _verrou(*args, **kwargs):
        raise DuckDBLockError("IO Error: Conflicting lock is held")

    monkeypatch.setattr("electricore.api.routers.flux._load_flux_df", _verrou)
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    bot = FakeBot()
    try:
        livre = asyncio.run(
            envoyer_document(
                bot,
                1,
                100,
                attente="Export r151",
                fetch=lambda: bot_client.get_xlsx("r151"),
                filename="r151.xlsx",
                caption="r151",
                libelle_erreur="Erreur export",
            )
        )
    finally:
        app.dependency_overrides.clear()

    assert livre is False
    _, _, texte, _ = bot.edits[-1]
    assert "Ingestion en cours" in texte
    assert "503 Service Unavailable" not in texte


def test_get_sante_obtient_les_signalements_via_l_api(monkeypatch):
    """La surveillance et `/sante` lisent les signalements par GET /sante (#790)."""
    corps = {
        "contract_version": 1,
        "mois": "2026-11-01",
        "signalements": [
            {"code": "taux_perime", "sujet": {"type": "referentiel", "designation": "TURPE"}, "mesures": {}}
        ],
    }
    monkeypatch.setattr("electricore.api.routers.sante.sante", lambda **_: corps)
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    try:
        reponse = asyncio.run(bot_client.get_sante())
    finally:
        app.dependency_overrides.clear()

    assert [s["code"] for s in reponse["signalements"]] == ["taux_perime"]


def test_get_sante_transmet_le_sujet_demande(monkeypatch):
    """La boucle rapide ne demande que les sujets légers (`?sujet=`), sans calcul du mois."""
    recus = []
    monkeypatch.setattr(
        "electricore.api.routers.sante.sante",
        lambda **kw: recus.append(kw["sujet"]) or {"contract_version": 1, "mois": None, "signalements": []},
    )
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    bot_client = ElectriCoreClient(transport=httpx.ASGITransport(app=app))
    try:
        asyncio.run(bot_client.get_sante(sujet="exploitation"))
    finally:
        app.dependency_overrides.clear()

    assert recus == ["exploitation"]


# =============================================================================
# Contrat typé bot↔API, tier A (#639, PRD #552) : le client valide le JSON au
# travers du modèle de `api.models` et retourne la classe, plus de dict cru.
# =============================================================================


def _round_trip(appel):
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    try:
        return asyncio.run(appel(ElectriCoreClient(transport=httpx.ASGITransport(app=app))))
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def job_connu(monkeypatch):
    from datetime import datetime

    from electricore.api.services import ingestion_service

    job = ingestion_service.JobIngestion(
        id="abcdef12-0000",
        mode="all",
        status=ingestion_service.StatutIngestion.failed,
        started_at=datetime(2026, 6, 11, 3, 0),
        error="boom",
    )
    monkeypatch.setitem(ingestion_service._jobs, job.id, job)
    return job


def test_get_jobs_retourne_des_jobs_types(job_connu):
    from datetime import datetime

    from electricore.api.models import IngestionJobResponse

    jobs = _round_trip(lambda c: c.get_jobs(limit=50))

    (job,) = [j for j in jobs if j.id == job_connu.id]
    assert isinstance(job, IngestionJobResponse)
    assert job.status == "failed"
    assert job.started_at == datetime(2026, 6, 11, 3, 0)


def test_get_job_retourne_un_job_type(job_connu):
    from electricore.api.models import IngestionJobResponse

    job = _round_trip(lambda c: c.get_job(job_connu.id))

    assert isinstance(job, IngestionJobResponse)
    assert job.error == "boom"


def test_get_millesimes_retourne_des_millesimes_types():
    from electricore.api.models import MillesimeResponse

    millesimes = _round_trip(lambda c: c.get_millesimes())

    assert millesimes and all(isinstance(m, MillesimeResponse) for m in millesimes)
    assert {m.taxe for m in millesimes} >= {"TURPE", "Accise", "CTA"}


# Contrat typé, tranche provision (#640) : endpoint bi-consommateur → le bot parse
# au travers du *contrat publié* `electricore_client` (amendement PRD #552).


def test_get_provision_estimation_retourne_le_contrat_publie(monkeypatch):
    import datetime as dt

    from electricore_client.models import RapportProvision

    from electricore.core.builds.rapport_provision import estimer
    from tests.unit.test_pipeline_provision import charger_golden_r67

    monkeypatch.setattr(
        "electricore.api.routers.provision._estimer",
        lambda pdl: estimer(charger_golden_r67(), pdl, dt.date(2026, 6, 27)),
    )

    rapport = _round_trip(lambda c: c.get_provision_estimation("99054135750249"))

    assert isinstance(rapport, RapportProvision)
    assert rapport.trouve is True
    assert rapport.estimation.energie_base_mensuel_kwh is not None
