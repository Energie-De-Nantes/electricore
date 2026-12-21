"""Tests du domaine `/provision` (`electricore/bot/handlers/provision.py`) — #487.

Estimation de provision d'un lissé par PDL : texte (provision base/HP/HC + couverture +
qualité + signal), pas d'export. Commande ERP-agnostique (pas de garde no-ERP).

Contrat typé (#640, PRD #552 amendé) : le formateur prend le *contrat publié*
`electricore_client.models.RapportProvision` — testé en direct, sans ASGI.
"""

import asyncio

import pytest
from electricore_client.models import EstimationProvision, RapportProvision

from electricore.api.config import settings
from electricore.bot.handlers import provision as handlers_provision
from tests.unit.telegram_fakes import FakeBot, contexte, update_commande


def _estimation(**overrides) -> EstimationProvision:
    est = {
        "pdl": "PDL1",
        "energie_base_kwh": 1200.0,
        "energie_hp_kwh": None,
        "energie_hc_kwh": None,
        "energie_base_mensuel_kwh": 100.0,
        "energie_hp_mensuel_kwh": None,
        "energie_hc_mensuel_kwh": None,
        "couverture_debut": "2025-06-01",
        "couverture_fin": "2026-06-01",
        "couverture_mois": 12.0,
        "couverture_suffisante": True,
        "profondeur_cadran": "base",
        "qualite": "réelle",
        "presence_regularisation": False,
        "signal_alertable": False,
    }
    est.update(overrides)
    return EstimationProvision.model_validate(est)


def _rapport(pdl: str, estimation: EstimationProvision | None) -> RapportProvision:
    return RapportProvision(pdl=pdl, as_of="2026-06-27", trouve=estimation is not None, estimation=estimation)


class FakeClient:
    def __init__(self, body: RapportProvision | None):
        self.appels: list[str] = []
        self._body = body

    async def get_provision_estimation(self, pdl: str) -> RapportProvision:
        self.appels.append(pdl)
        return self._body


@pytest.fixture(autouse=True)
def _autorise(monkeypatch):
    monkeypatch.setattr(type(settings), "get_telegram_allowed_users", lambda self: {42})


def _brancher(monkeypatch, body: RapportProvision | None) -> FakeClient:
    fake = FakeClient(body)
    monkeypatch.setattr(handlers_provision, "ElectriCoreClient", lambda: fake)
    return fake


def test_provision_sans_argument_affiche_usage(monkeypatch):
    client = _brancher(monkeypatch, None)
    update = update_commande()

    asyncio.run(handlers_provision.cmd_provision(update, contexte()))

    ((texte, _),) = update.effective_message.replies
    assert "Usage" in texte and "/provision" in texte
    assert client.appels == []


def test_provision_avec_pdl_affiche_provision_et_couverture(monkeypatch):
    body = _rapport("PDL1", _estimation())
    client = _brancher(monkeypatch, body)
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_provision.cmd_provision(update, contexte(args=["PDL1"], bot=bot)))

    assert client.appels == ["PDL1"]
    _, _, texte, _ = bot.edits[-1]
    assert "100 kWh/mois" in texte  # provision base /12 plate
    assert "1200 kWh/an" in texte
    assert "12.0 mois" in texte  # couverture
    assert "réelle" in texte
    # Zéro € dans le rendu (kWh uniquement, ADR-0016/0027).
    assert "€" not in texte


def test_provision_signal_alertable_remonte(monkeypatch):
    body = _rapport(
        "PDL2",
        _estimation(couverture_mois=6.0, couverture_suffisante=False, qualite="estimée", signal_alertable=True),
    )
    _brancher(monkeypatch, body)
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_provision.cmd_provision(update, contexte(args=["PDL2"], bot=bot)))

    _, _, texte, _ = bot.edits[-1]
    assert "🔔" in texte  # signal alertable affiché
    assert "estimée" in texte


def test_provision_propage_la_profondeur_hp_hc(monkeypatch):
    """#488 : profondeur WIDE → le bot affiche HP/HC + la profondeur déclarée."""
    body = _rapport(
        "P4",
        _estimation(
            energie_base_kwh=600.0,
            energie_hp_kwh=360.0,
            energie_hc_kwh=240.0,
            energie_base_mensuel_kwh=50.0,
            energie_hp_mensuel_kwh=30.0,
            energie_hc_mensuel_kwh=20.0,
            profondeur_cadran="4_cadrans",
        ),
    )
    _brancher(monkeypatch, body)
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_provision.cmd_provision(update, contexte(args=["P4"], bot=bot)))

    _, _, texte, _ = bot.edits[-1]
    assert "HP : <b>30 kWh/mois</b>" in texte
    assert "HC : <b>20 kWh/mois</b>" in texte
    assert "4_cadrans" in texte


def test_provision_pdl_sans_r67(monkeypatch):
    body = _rapport("PDLX", None)
    _brancher(monkeypatch, body)
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_provision.cmd_provision(update, contexte(args=["PDLX"], bot=bot)))

    _, _, texte, _ = bot.edits[-1]
    assert "Aucune mesure R67" in texte or "impossible" in texte


# =============================================================================
# Formateur en direct (#640) : modèle construit à la main → HTML, sans handler.
# =============================================================================


def test_formater_estimation_rend_le_rapport_complet():
    texte = handlers_provision.formater_estimation(
        _rapport("PDL1", _estimation(presence_regularisation=True, signal_alertable=True))
    )

    assert texte == (
        "<b>Provision estimée</b> — <code>PDL1</code>\n"
        "Provision mensuelle (/12 plate) :\n"
        "  • Base : <b>100 kWh/mois</b> (1200 kWh/an)\n"
        "Profondeur cadran : base\n"
        "Couverture : ✅ 12.0 mois (2025-06-01 → 2026-06-01)\n"
        "Qualité : réelle · régularisation présente\n"
        "🔔 Signal : estimation à vérifier (couverture insuffisante ou qualité estimée)."
    )


def test_formater_estimation_sans_plage_de_couverture():
    texte = handlers_provision.formater_estimation(
        _rapport("PDL1", _estimation(couverture_debut=None, couverture_fin=None, couverture_suffisante=False))
    )

    assert "Couverture : ⚠️ 12.0 mois\n" in texte


def test_formater_estimation_pdl_introuvable():
    texte = handlers_provision.formater_estimation(_rapport("PDLX", None))

    assert texte == (
        "<b>Provision</b> — <code>PDLX</code>\n"
        "Aucune mesure R67 dans la fenêtre de 12 mois : estimation impossible (repli manuel)."
    )
