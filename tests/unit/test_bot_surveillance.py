"""Tests de la surveillance (`electricore/bot/surveillance.py`) — #157, #186, #790.

Le bot lit les signalements de `GET /sante` (pur client HTTP, ADR-0060) et annonce
dans le chat de notification chaque signalement nouveau, une fois, puis de nouveau si ses
mesures changent (sauf `contrat_mois`).
L'amorçage au démarrage est silencieux ; un envoi raté est retenté.
"""

import asyncio

from electricore.bot import surveillance
from tests.unit.telegram_fakes import FakeBot


class FakeClient:
    """Comme `GET /sante` : `sujet` filtre et rend `mois: null` ; l'appel complet calcule le mois."""

    def __init__(self, signalements, sans_periode: bool = False):
        self.signalements = signalements
        self.sans_periode = sans_periode

    async def get_sante(self, sujet: str | None = None) -> dict:
        if sujet:
            garde = [s for s in self.signalements if s["sujet"]["type"] == sujet]
            return {"contract_version": 1, "mois": None, "signalements": garde}
        if self.sans_periode:
            raise RuntimeError("503 aucune période calculée")
        return {"contract_version": 1, "mois": "2026-11-01", "signalements": self.signalements}


def _job(job_id: str = "aaaa1111-2222", mode: str = "all", erreur: str = "boom") -> dict:
    return {
        "code": "job_ingestion_en_echec",
        "sujet": {"type": "exploitation", "designation": job_id},
        "mesures": {"job_id": job_id, "mode": mode, "date": "2026-11-12T03:00:00", "erreur": erreur},
    }


def _verifier(bot, client, vus, chat_id="-1", lire=surveillance.lire_exploitation):
    asyncio.run(surveillance.verifier(lire, bot, client, vus, chat_id=chat_id))


def test_un_job_en_echec_est_annonce_meme_sans_aucune_periode_calculee():
    bot = FakeBot()

    _verifier(bot, FakeClient([_job(job_id="aaaa1111-2222")], sans_periode=True), set())

    ((_, texte),) = bot.messages
    assert "aaaa1111" in texte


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
        async def get_sante(self, sujet=None):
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

    vus = asyncio.run(surveillance.amorcer(surveillance.lire_exploitation, client))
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

        async def get_sante(self, sujet=None):
            if self.panne:
                raise ConnectionError("api down")
            return await super().get_sante(sujet)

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
        "mesures": {
            "dates_bornes": [date_borne],
            "dernier_releve_contrat": "2026-11-01",
            "dernier_releve_r64_parc": "2026-11-28",
            "dernier_releve_r151_parc": "2026-11-29",
        },
    }


def test_une_vague_de_signalements_de_donnee_tient_en_un_seul_message():
    """À l'arrivée d'un mois, des dizaines de bornes manquantes : un récapitulatif, pas une rafale."""
    bot = FakeBot()
    futur = {"code": "code_futur", "sujet": {"type": "parc"}, "mesures": {}}
    client = FakeClient([_borne(f"RSC-{i}") for i in range(40)] + [futur])

    _verifier(bot, client, set(), lire=surveillance.lire_donnee)

    ((_, texte),) = bot.messages
    assert "borne_manquante" in texte and "40" in texte
    assert "code_futur" in texte and "/sante" in texte


def test_un_code_d_exploitation_inconnu_du_bot_est_quand_meme_annonce():
    bot = FakeBot()
    inconnu = {"code": "disque_plein", "sujet": {"type": "exploitation", "designation": "volume-data"}, "mesures": {}}

    _verifier(bot, FakeClient([inconnu]), set())

    ((_, texte),) = bot.messages
    assert "disque_plein" in texte and "volume-data" in texte


def test_le_taux_perime_porte_la_consigne_propre_a_la_taxe():
    bot = FakeBot()
    taux = {**_TAUX_TURPE, "mesures": {**_TAUX_TURPE["mesures"], "consigne": "vérifier la délibération CRE"}}

    _verifier(bot, FakeClient([taux]), set())

    ((_, texte),) = bot.messages
    assert "vérifier la délibération CRE" in texte


def test_les_deux_lectures_ne_se_recouvrent_pas():
    """Les jobs et taux passent par la lecture rapide ; la lecture lente ne les ré-annonce pas,
    et réduire le `vus` de l'une n'efface pas les clés de l'autre (lectures disjointes)."""
    bot = FakeBot()
    client = FakeClient([_job(), _TAUX_TURPE, _borne("RSC-1")])
    vus_rapide, vus_lent = set(), set()

    for _ in range(2):
        _verifier(bot, client, vus_rapide, lire=surveillance.lire_exploitation)
        _verifier(bot, client, vus_lent, lire=surveillance.lire_donnee)

    textes = [t for _, t in bot.messages]
    assert len(textes) == 3
    assert sum("borne_manquante" in t for t in textes) == 1 and not any("🚨" in t for t in textes[2:])


# --- Mesures qui changent : ré-annonce, sauf contrat_mois (dates de dernier relevé quotidiennes) ---


def test_un_taux_perime_dont_l_echeance_change_est_reannonce():
    bot = FakeBot()
    client = FakeClient([_TAUX_TURPE])
    vus: set = set()

    _verifier(bot, client, vus)
    client.signalements = [{**_TAUX_TURPE, "mesures": {**_TAUX_TURPE["mesures"], "attendu_depuis": "2027-02-01"}}]
    _verifier(bot, client, vus)

    assert len(bot.messages) == 2 and "2027-02-01" in bot.messages[-1][1]


def _flux(*sequences: str) -> dict:
    return {
        "code": "sequence_manquante",
        "sujet": {"type": "flux", "flux": "R15"},
        "mesures": {"trous": [{"cle_sequence": "R15|GRD-TEST|0001", "sequences": s} for s in sequences]},
    }


def test_un_flux_deja_signale_qui_gagne_un_trou_reapparait_au_recapitulatif():
    bot = FakeBot()
    client = FakeClient([_flux("00003")])
    vus: set = set()

    _verifier(bot, client, vus, lire=surveillance.lire_donnee)
    client.signalements = [_flux("00003", "00007")]
    _verifier(bot, client, vus, lire=surveillance.lire_donnee)

    assert len(bot.messages) == 2 and "sequence_manquante" in bot.messages[-1][1]


def _classes(*classes: tuple[str, int]) -> dict:
    return {
        "code": "classe_sans_cadran",
        "sujet": {"type": "flux", "flux": "R151"},
        "mesures": {
            "classes": [
                {"id_calendrier": "DN999999", "classe_temporelle": c, "n_valeurs": n, "n_pdl": 1} for c, n in classes
            ]
        },
    }


def test_une_classe_sans_cadran_dont_seuls_les_comptes_bougent_n_est_pas_reannoncee():
    """Les comptes grossissent à chaque relevé reçu : seule une nouvelle classe est ré-annoncée."""
    bot = FakeBot()
    client = FakeClient([_classes(("INCONNU", 3))])
    vus: set = set()

    _verifier(bot, client, vus, lire=surveillance.lire_donnee)
    client.signalements = [_classes(("INCONNU", 40))]
    _verifier(bot, client, vus, lire=surveillance.lire_donnee)
    assert len(bot.messages) == 1 and "classe_sans_cadran" in bot.messages[0][1]

    client.signalements = [_classes(("INCONNU", 41), ("THN", 1))]
    _verifier(bot, client, vus, lire=surveillance.lire_donnee)
    assert len(bot.messages) == 2


def test_une_borne_manquante_dont_seuls_les_derniers_releves_bougent_n_est_pas_reannoncee():
    bot = FakeBot()
    client = FakeClient([_borne("RSC-1")])
    vus: set = set()

    _verifier(bot, client, vus, lire=surveillance.lire_donnee)
    borne = _borne("RSC-1")
    client.signalements = [{**borne, "mesures": {**borne["mesures"], "dernier_releve_r64_parc": "2026-11-30"}}]
    _verifier(bot, client, vus, lire=surveillance.lire_donnee)

    assert len(bot.messages) == 1
