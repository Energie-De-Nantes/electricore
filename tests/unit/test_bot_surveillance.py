"""Tests de la surveillance (`electricore/bot/surveillance.py`) — #157, #186, #790.

Le bot lit les signalements de `GET /sante` (pur client HTTP, ADR-0060) et annonce
dans le chat de notification chaque signalement nouveau, une fois (clé : code + sujet).
L'amorçage au démarrage est silencieux ; un envoi raté est retenté.
"""

import asyncio

from electricore.bot import surveillance
from tests.unit.telegram_fakes import FakeBot


class FakeClient:
    def __init__(self, signalements):
        self.signalements = signalements

    async def get_sante(self) -> dict:
        return {"contract_version": 1, "mois": "2026-11-01", "signalements": self.signalements}


def _job(job_id: str = "aaaa1111-2222", mode: str = "all", erreur: str = "boom") -> dict:
    return {
        "code": "job_ingestion_en_echec",
        "sujet": {"type": "exploitation", "designation": job_id},
        "mesures": {"job_id": job_id, "mode": mode, "date": "2026-11-12T03:00:00", "erreur": erreur},
    }


def _verifier(bot, client, vus, chat_id="-1"):
    asyncio.run(surveillance.verifier_sante(bot, client, vus, chat_id=chat_id))


def test_un_job_en_echec_est_annonce_dans_le_chat_de_notification():
    bot = FakeBot()

    _verifier(bot, FakeClient([_job(job_id="aaaa1111-2222", mode="all", erreur="boom")]), set(), chat_id="-100123")

    ((chat_id, texte),) = bot.messages
    assert chat_id == "-100123"
    assert "🚨" in texte and "all" in texte and "aaaa1111" in texte and "boom" in texte


def test_un_signalement_n_est_annonce_qu_une_fois():
    bot = FakeBot()
    client = FakeClient([_job()])
    vus: set = set()

    _verifier(bot, client, vus)
    _verifier(bot, client, vus)

    assert len(bot.messages) == 1


def test_un_envoi_rate_est_retente_au_passage_suivant():
    class BotCasse(FakeBot):
        casse = True

        async def send_message(self, chat_id, text: str, **kwargs):
            if self.casse:
                raise ConnectionError("telegram down")
            await super().send_message(chat_id, text, **kwargs)

    bot = BotCasse()
    client = FakeClient([_job()])
    vus: set = set()

    _verifier(bot, client, vus)
    assert bot.messages == []

    bot.casse = False
    _verifier(bot, client, vus)
    assert len(bot.messages) == 1


def test_une_api_indisponible_n_interrompt_pas_la_surveillance():
    class ClientCasse:
        async def get_sante(self):
            raise ConnectionError("api down")

    bot = FakeBot()

    _verifier(bot, ClientCasse(), set())

    assert bot.messages == []


_TAUX_TURPE = {
    "code": "taux_perime",
    "sujet": {"type": "referentiel", "designation": "TURPE"},
    "mesures": {"taxe": "TURPE", "attendu_depuis": "2026-08-01", "dernier_start": "2025-08-01"},
}


def test_un_taux_perime_est_annonce_avec_ses_dates():
    bot = FakeBot()

    _verifier(bot, FakeClient([_TAUX_TURPE]), set())

    ((_, texte),) = bot.messages
    assert "⚠️" in texte and "TURPE" in texte
    assert "2026-08-01" in texte and "2025-08-01" in texte


def test_l_amorcage_est_silencieux_et_seuls_les_nouveaux_signalements_sont_annonces():
    bot = FakeBot()
    client = FakeClient([_job(job_id="vieux"), _TAUX_TURPE])

    vus = asyncio.run(surveillance.amorcer(client))
    client.signalements = [_job(job_id="vieux"), _TAUX_TURPE, _job(job_id="nouveau1")]
    _verifier(bot, client, vus)

    ((_, texte),) = bot.messages
    assert "nouveau1" in texte


def test_un_signalement_disparu_puis_revenu_est_reannonce():
    """Un taux mis à jour puis de nouveau périmé au jalon suivant est re-signalé."""
    bot = FakeBot()
    client = FakeClient([_TAUX_TURPE])
    vus: set = set()

    _verifier(bot, client, vus)
    client.signalements = []
    _verifier(bot, client, vus)
    client.signalements = [_TAUX_TURPE]
    _verifier(bot, client, vus)

    assert len(bot.messages) == 2


def test_une_api_indisponible_n_oublie_pas_ce_qui_a_ete_annonce():
    class ClientIntermittent(FakeClient):
        panne = False

        async def get_sante(self):
            if self.panne:
                raise ConnectionError("api down")
            return await super().get_sante()

    bot = FakeBot()
    client = ClientIntermittent([_job()])
    vus: set = set()

    _verifier(bot, client, vus)
    client.panne = True
    _verifier(bot, client, vus)
    client.panne = False
    _verifier(bot, client, vus)

    assert len(bot.messages) == 1


def _borne(rsc: str, date_borne: str = "2026-12-01") -> dict:
    return {
        "code": "borne_manquante",
        "sujet": {"type": "contrat_mois", "ref_situation_contractuelle": rsc, "mois": "2026-11-01"},
        "mesures": {"date_borne": date_borne, "dernier_releve_r64": "2026-11-28", "dernier_releve_r151": "2026-11-29"},
    }


def test_une_vague_de_signalements_de_donnee_tient_en_un_seul_message():
    """À l'arrivée d'un mois, des dizaines de bornes manquantes : un récapitulatif, pas une rafale."""
    bot = FakeBot()
    futur = {"code": "code_futur", "sujet": {"type": "parc"}, "mesures": {}}
    client = FakeClient([_borne(f"RSC-{i}") for i in range(40)] + [futur])

    _verifier(bot, client, set())

    ((_, texte),) = bot.messages
    assert "borne_manquante" in texte and "40" in texte
    assert "code_futur" in texte and "/sante" in texte


def test_un_code_d_exploitation_inconnu_du_bot_est_quand_meme_annonce():
    bot = FakeBot()
    inconnu = {"code": "disque_plein", "sujet": {"type": "exploitation", "designation": "volume-data"}, "mesures": {}}

    _verifier(bot, FakeClient([inconnu]), set())

    ((_, texte),) = bot.messages
    assert "disque_plein" in texte and "volume-data" in texte
