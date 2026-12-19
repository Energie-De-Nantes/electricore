"""Tests du domaine `/taxes` (`electricore/bot/handlers/taxes.py`) — #155.

Accise TICFE et CTA : navigation par boutons (type → trimestre), trimestres
dérivés de la date courante, raccourcis texte inchangés. Remplace /taxes v1.
"""

import asyncio
from datetime import date

import httpx
import pytest

from electricore.api.config import settings
from electricore.api.models import MillesimeResponse
from electricore.bot.client import ElectriCoreClient
from electricore.bot.handlers import taxes as handlers_taxes
from tests.unit.telegram_fakes import (
    FakeBot,
    callbacks_du_markup,
    contexte,
    update_callback,
    update_commande,
)


class FakeClient:
    def __init__(self):
        self.appels: list[tuple[str, str | None]] = []

    async def get_accise_xlsx(self, trimestre: str | None = None) -> bytes:
        self.appels.append(("accise", trimestre))
        return b"PK\x03\x04accise"

    async def get_cta_xlsx(self, trimestre: str | None = None) -> bytes:
        self.appels.append(("cta", trimestre))
        return b"PK\x03\x04cta"

    async def get_millesimes(self) -> list[MillesimeResponse]:
        self.appels.append(("millesimes", None))
        return list(_MILLESIMES)


_MILLESIMES = (
    MillesimeResponse(
        taxe="TURPE",
        date_vigueur=date(2025, 8, 1),
        reference="Délibération CRE n° 2025-40 — https://www.cre.fr",
    ),
    MillesimeResponse(
        taxe="Accise",
        date_vigueur=date(2025, 8, 1),
        reference="LF 2025 — https://www.impots.gouv.fr",
        valeur=29.98,
        unite="€/MWh",
    ),
    MillesimeResponse(
        taxe="CTA",
        date_vigueur=date(2026, 2, 1),
        reference="Arrêté du 28 janvier 2026 — https://www.legifrance.gouv.fr",
        valeur=15.0,
        unite="%",
    ),
)


def test_formater_millesimes_rend_scalaires_et_grilles():
    """Formateur pur (#639) : millésimes typés construits à la main, rendu inchangé."""
    texte = handlers_taxes.formater_millesimes(list(_MILLESIMES))

    assert texte.splitlines() == [
        "<b>Millésimes des taux régulés</b>",
        "• <b>TURPE</b> — grille du 2025-08-01",
        "  réf. Délibération CRE n° 2025-40 — https://www.cre.fr",
        "• <b>Accise</b> — 29.98 €/MWh depuis le 2025-08-01",
        "  réf. LF 2025 — https://www.impots.gouv.fr",
        "• <b>CTA</b> — 15 % depuis le 2026-02-01",
        "  réf. Arrêté du 28 janvier 2026 — https://www.legifrance.gouv.fr",
    ]


@pytest.fixture(autouse=True)
def _autorise(monkeypatch):
    monkeypatch.setattr(type(settings), "get_telegram_allowed_users", lambda self: {42})
    # Domaine ERP-dépendant : on teste son comportement, pas la garde no-ERP (#159).
    monkeypatch.setattr(type(settings), "is_odoo_configured", property(lambda self: True))


@pytest.fixture
def client(monkeypatch) -> FakeClient:
    fake = FakeClient()
    monkeypatch.setattr(handlers_taxes, "ElectriCoreClient", lambda: fake)
    return fake


# =============================================================================
# Trimestres dérivés de la date courante
# =============================================================================


def test_derniers_trimestres_en_milieu_d_annee():
    assert handlers_taxes.derniers_trimestres(date(2026, 6, 11), n=4) == [
        "2026-T1",
        "2025-T4",
        "2025-T3",
        "2025-T2",
    ]


def test_derniers_trimestres_en_janvier():
    assert handlers_taxes.derniers_trimestres(date(2026, 1, 15), n=4) == [
        "2025-T4",
        "2025-T3",
        "2025-T2",
        "2025-T1",
    ]


# =============================================================================
# Navigation par boutons
# =============================================================================


def test_taxes_sans_argument_propose_accise_et_cta(client):
    update = update_commande()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte()))

    ((_, kwargs),) = update.effective_message.replies
    assert {"taxes:choix:accise", "taxes:choix:cta"} <= callbacks_du_markup(kwargs)
    assert client.appels == []


def test_callback_choix_accise_propose_les_trimestres(client):
    update = update_callback("taxes:choix:accise")
    bot = FakeBot()

    asyncio.run(handlers_taxes.on_callback(update, contexte(bot=bot)))

    (_, _, _, kwargs) = bot.edits[-1]
    callbacks = callbacks_du_markup(kwargs)
    trimestres = handlers_taxes.derniers_trimestres(date.today())
    assert {f"taxes:run:accise:{t}" for t in trimestres} <= callbacks
    assert "taxes:run:accise:all" in callbacks, "option toutes périodes"
    assert "taxes:menu" in callbacks, "retour"


def test_callback_run_accise_trimestre_envoie_le_document(client):
    update = update_callback("taxes:run:accise:2025-T4")
    bot = FakeBot()

    asyncio.run(handlers_taxes.on_callback(update, contexte(bot=bot)))

    assert client.appels == [("accise", "2025-T4")]
    ((_, kwargs),) = bot.documents
    assert kwargs["filename"] == "accise_2025-T4.xlsx"


def test_callback_run_cta_toutes_periodes(client):
    update = update_callback("taxes:run:cta:all")
    bot = FakeBot()

    asyncio.run(handlers_taxes.on_callback(update, contexte(bot=bot)))

    assert client.appels == [("cta", None)]
    ((_, kwargs),) = bot.documents
    assert kwargs["filename"] == "cta.xlsx"


# =============================================================================
# Millésimes des taux régulés (#185, ADR-0024)
# =============================================================================


def test_menu_propose_les_millesimes(client):
    update = update_commande()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte()))

    ((_, kwargs),) = update.effective_message.replies
    assert "taxes:millesimes" in callbacks_du_markup(kwargs)


def test_callback_millesimes_affiche_les_trois_registres(client):
    update = update_callback("taxes:millesimes")
    bot = FakeBot()

    asyncio.run(handlers_taxes.on_callback(update, contexte(bot=bot)))

    assert client.appels == [("millesimes", None)]
    (_, _, texte, kwargs) = bot.edits[-1]
    assert "TURPE" in texte and "Accise" in texte and "CTA" in texte
    assert "29.98 €/MWh" in texte and "depuis le 2025-08-01" in texte, "démo cible ADR-0024"
    assert "réf." in texte and "https://www.cre.fr" in texte
    assert "taxes:menu" in callbacks_du_markup(kwargs), "retour"


def test_raccourci_millesimes(client):
    update = update_commande()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte(args=["millesimes"])))

    assert client.appels == [("millesimes", None)]
    ((texte, _),) = update.effective_message.replies
    assert "CTA" in texte and "15" in texte


# =============================================================================
# Raccourcis texte (contrat v1 inchangé)
# =============================================================================


def test_raccourci_accise_avec_trimestre(client):
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte(args=["accise", "2025-T1"], bot=bot)))

    assert client.appels == [("accise", "2025-T1")]


def test_raccourci_cta_sans_trimestre(client):
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte(args=["cta"], bot=bot)))

    assert client.appels == [("cta", None)]


def test_raccourci_inconnu_affiche_l_usage(client):
    update = update_commande()

    asyncio.run(handlers_taxes.cmd_taxes(update, contexte(args=["bogus"])))

    ((texte, _),) = update.effective_message.replies
    assert "accise" in texte and "cta" in texte
    assert client.appels == []


# =============================================================================
# Régression incident 2026-06-12 — 503 cryptique pendant l'ingestion (#171)
# =============================================================================


def test_cta_pendant_l_ingestion_affiche_le_detail_api(monkeypatch):
    """Bout en bout côté bot : l'API répond 503 + detail (base verrouillée par
    l'ingestion), l'opérateur lit ce détail — pas la ligne de statut httpx."""
    detail = "Ingestion en cours — la base de données est en cours d'écriture. Réessaie dans quelques minutes."

    def _base_verrouillee(request):
        return httpx.Response(503, json={"detail": detail})

    monkeypatch.setattr(
        handlers_taxes,
        "ElectriCoreClient",
        lambda: ElectriCoreClient(transport=httpx.MockTransport(_base_verrouillee)),
    )
    update = update_callback("taxes:run:cta:2025-T4")
    bot = FakeBot()

    asyncio.run(handlers_taxes.on_callback(update, contexte(bot=bot)))

    assert bot.documents == [], "pas de document pendant le verrou"
    _, _, texte, _ = bot.edits[-1]
    assert "Ingestion en cours" in texte
    assert "Server error" not in texte, "la ligne de statut httpx ne doit plus fuiter dans le chat"


def test_trimestre_cta_non_termine_affiche_le_motif_de_l_api(monkeypatch):
    """422 `precondition` de la déclaration (#746) : le motif de l'API, pas une stacktrace."""
    from electricore.bot.client import APIError

    class Refus:
        async def get_cta_xlsx(self, trimestre=None):
            raise APIError("Le trimestre 2026-T4 n'est pas terminé (calcul arrêté au 2026-11-01)", 422)

    monkeypatch.setattr(handlers_taxes, "ElectriCoreClient", Refus)
    bot = FakeBot()

    asyncio.run(handlers_taxes.cmd_taxes(update_commande(), contexte(args=["cta", "2026-T4"], bot=bot)))

    texte = bot.edits[-1][2]
    assert texte.startswith("❌") and "2026-T4 n'est pas terminé" in texte
    assert "Traceback" not in texte
    assert bot.documents == []


def test_get_cta_xlsx_appelle_la_declaration():
    """Le client bot cible `/taxes/cta/declaration.xlsx`, plus le legacy `rapport.xlsx` (#746)."""
    vus: list[httpx.URL] = []

    def handler(request: httpx.Request) -> httpx.Response:
        vus.append(request.url)
        return httpx.Response(200, content=b"PK\x03\x04")

    asyncio.run(ElectriCoreClient(transport=httpx.MockTransport(handler)).get_cta_xlsx("2025-T4"))

    assert vus[0].path == "/taxes/cta/declaration.xlsx"
    assert vus[0].params.get("trimestre") == "2025-T4"


def test_vrai_422_precondition_remonte_le_detail_dans_le_chat(monkeypatch):
    """Bout en bout côté bot : un vrai 422 (`detail` JSON) traverse `_lever_pour_statut`."""
    motif = (
        "Le trimestre 2026-T4 n'est pas terminé (calcul arrêté au 2026-11-01) : seul un trimestre terminé se déclare."
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, json={"detail": motif}, headers={"X-Error-Kind": "precondition"})

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(handlers_taxes, "ElectriCoreClient", lambda: ElectriCoreClient(transport=transport))
    bot = FakeBot()

    asyncio.run(handlers_taxes.cmd_taxes(update_commande(), contexte(args=["cta", "2026-T4"], bot=bot)))

    texte = bot.edits[-1][2]
    assert "seul un trimestre terminé se déclare" in texte
    assert "Client error" not in texte
    assert bot.documents == []
