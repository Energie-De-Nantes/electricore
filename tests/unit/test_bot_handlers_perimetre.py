"""Tests du domaine `/perimetre` (`electricore/bot/handlers/perimetre.py`) — #154.

Entrées (PMES, MES, CFNE) et sorties (RES, CFNS) du périmètre, vues métier du
C15 — vocabulaire du glossaire core. Remplace /entrees et /sorties v1.
"""

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from electricore.api.config import settings
from electricore.api.models import AffaireOuverte
from electricore.bot.handlers import perimetre as handlers_perimetre
from tests.unit.telegram_fakes import (
    FakeBot,
    callbacks_du_markup,
    contexte,
    update_callback,
    update_commande,
)


def _affaire(**champs) -> AffaireOuverte:
    """`AffaireOuverte` construite à la main (contrat de wire interne, #641) : seuls les
    champs du cas testé sont donnés, le reste prend une valeur neutre."""
    jour = datetime(2024, 11, 20, 9, tzinfo=ZoneInfo("Europe/Paris"))
    defauts = {
        "affaire_id": "A1",
        "origine": "initiee",
        "prestation": "CFN",
        "prestation_libelle": None,
        "est_reclamation": False,
        "pdl": "99000000000017",
        "segment": "C5",
        "dernier_etat": "DMTR",
        "dernier_etat_libelle": None,
        "dernier_jalon_date": jour,
        "premier_jalon_date": jour,
        "anciennete_jours": 0,
    }
    return AffaireOuverte(**{**defauts, **champs})


class FakeClient:
    def __init__(self):
        self.exports: list[str] = []
        self.affaires_appels = 0

    async def get_entrees_xlsx(self) -> bytes:
        self.exports.append("entrees")
        return b"PK\x03\x04entrees"

    async def get_sorties_xlsx(self) -> bytes:
        self.exports.append("sorties")
        return b"PK\x03\x04sorties"

    async def get_perimetre_pdls_csv(self) -> bytes:
        self.exports.append("pdls")
        return b"pdl\n99000000000017\n"

    async def get_affaires_ouvertes(self) -> list[AffaireOuverte]:
        self.affaires_appels += 1
        return [
            _affaire(
                prestation_libelle="Changement de fournisseur",
                dernier_etat="INPL",
                dernier_etat_libelle="Intervention planifiée",
                anciennete_jours=5,
            )
        ]


@pytest.fixture(autouse=True)
def _autorise(monkeypatch):
    monkeypatch.setattr(type(settings), "get_telegram_allowed_users", lambda self: {42})


@pytest.fixture
def client(monkeypatch) -> FakeClient:
    fake = FakeClient()
    monkeypatch.setattr(handlers_perimetre, "ElectriCoreClient", lambda: fake)
    return fake


def test_perimetre_sans_argument_ouvre_le_clavier(client):
    update = update_commande()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte()))

    ((_, kwargs),) = update.effective_message.replies
    assert {"perimetre:entrees", "perimetre:sorties"} <= callbacks_du_markup(kwargs)
    assert client.exports == []


def test_callback_entrees_envoie_le_document(client):
    update = update_callback("perimetre:entrees")
    bot = FakeBot()

    asyncio.run(handlers_perimetre.on_callback(update, contexte(bot=bot)))

    assert client.exports == ["entrees"]
    ((_, kwargs),) = bot.documents
    assert kwargs["filename"] == "entrees_c15.xlsx"
    assert "PMES" in kwargs["caption"]


def test_callback_sorties_envoie_le_document(client):
    update = update_callback("perimetre:sorties")
    bot = FakeBot()

    asyncio.run(handlers_perimetre.on_callback(update, contexte(bot=bot)))

    assert client.exports == ["sorties"]
    ((_, kwargs),) = bot.documents
    assert kwargs["filename"] == "sorties_c15.xlsx"


def test_callback_pdls_envoie_le_csv(client):
    update = update_callback("perimetre:pdls")
    bot = FakeBot()

    asyncio.run(handlers_perimetre.on_callback(update, contexte(bot=bot)))

    assert client.exports == ["pdls"]
    ((_, kwargs),) = bot.documents
    assert kwargs["filename"] == "perimetre_pdls.csv"
    assert "M023" in kwargs["caption"]


def test_menu_propose_les_pdls(client):
    update = update_commande()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte()))

    ((_, kwargs),) = update.effective_message.replies
    assert "perimetre:pdls" in callbacks_du_markup(kwargs)


@pytest.mark.parametrize("raccourci,export", [("entrees", "entrees"), ("sorties", "sorties"), ("pdls", "pdls")])
def test_raccourcis_texte(client, raccourci, export):
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte(args=[raccourci], bot=bot)))

    assert client.exports == [export]


def test_raccourci_inconnu_affiche_l_usage(client):
    update = update_commande()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte(args=["bogus"])))

    ((texte, _),) = update.effective_message.replies
    assert "entrees" in texte and "sorties" in texte
    assert client.exports == []


# =============================================================================
# Affaires SGE en cours (cockpit read-only, #276)
# =============================================================================


def test_formater_affaires_liste_etat_et_anciennete():
    txt = handlers_perimetre._formater_affaires(
        [
            _affaire(
                prestation_libelle="Changement de fournisseur",
                dernier_etat="INPL",
                dernier_etat_libelle="Intervention planifiée",
                anciennete_jours=5,
            )
        ]
    )
    assert txt == (
        "<b>Affaires en cours</b> (1) :\n"
        "• <code>99000000000017</code> — Changement de fournisseur · Intervention planifiée · 5 j"
    )


def test_formater_affaires_sans_libelle_affiche_les_codes():
    """Libellés absents (nullable au seam) → le code prestation / état s'affiche."""
    txt = handlers_perimetre._formater_affaires([_affaire(prestation="MES", dernier_etat="ENCO")])
    assert "— MES · ENCO · 0 j" in txt


def test_formater_affaires_reclamation_nommee():
    """Une réclamation (sans prestation, #762) est nommée comme telle, pas « ? »."""
    txt = handlers_perimetre._formater_affaires(
        [_affaire(pdl="99000000000062", prestation=None, est_reclamation=True, dernier_etat="ENCO", anciennete_jours=4)]
    )
    assert "Réclamation" in txt


def test_formater_affaires_vide():
    txt = handlers_perimetre._formater_affaires([])
    assert "aucune" in txt.lower()


def test_formater_affaires_tronque_sous_la_limite_telegram():
    """Une liste qui dépasserait 4096 car. est raccourcie aux frontières de lignes —
    sinon edit_message_text échoue et le bot reste muet."""
    affaires = [
        _affaire(
            pdl=f"{i:014d}",
            prestation="CST",
            prestation_libelle="Changement de structure tarifaire",
            dernier_etat_libelle="Demande recevable",
            anciennete_jours=500 - i,
        )
        for i in range(80)
    ]
    txt = handlers_perimetre._formater_affaires(affaires)
    assert len(txt) <= 4096
    assert "autres" in txt  # mention de troncature
    assert "(80)" in txt  # l'en-tête garde le compte total


def test_menu_propose_les_affaires(client):
    update = update_commande()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte()))

    ((_, kwargs),) = update.effective_message.replies
    assert "perimetre:affaires" in callbacks_du_markup(kwargs)


def test_callback_affaires_affiche_la_liste(client):
    update = update_callback("perimetre:affaires")
    bot = FakeBot()

    asyncio.run(handlers_perimetre.on_callback(update, contexte(bot=bot)))

    assert client.affaires_appels == 1
    assert client.exports == []  # vue texte, pas d'export XLSX
    textes = " ".join(texte for _, _, texte, _ in bot.edits)
    assert "Intervention planifiée" in textes


def test_raccourci_texte_affaires(client):
    update = update_commande()
    bot = FakeBot()

    asyncio.run(handlers_perimetre.cmd_perimetre(update, contexte(args=["affaires"], bot=bot)))

    assert client.affaires_appels == 1
