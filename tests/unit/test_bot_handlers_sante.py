"""Tests du domaine `/sante` (`electricore/bot/handlers/sante.py`) — #790.

Le bot lit les signalements de `GET /sante` et les résume par code, sans rien calculer
(ADR-0060). Commande ERP-agnostique (pas de garde no-ERP).
"""

import asyncio

import pytest

from electricore.api.config import settings
from electricore.bot.app import build_application
from electricore.bot.handlers import sante as handlers_sante
from electricore.bot.handlers.start import commandes_disponibles
from tests.unit.telegram_fakes import FakeBot, contexte, update_commande


def _corps(signalements: list[dict]) -> dict:
    return {"contract_version": 1, "mois": "2026-11-01", "signalements": signalements}


def test_rien_a_signaler_est_dit_clairement():
    texte = handlers_sante.formater_sante(_corps([]))

    assert "2026-11" in texte and "Rien à signaler" in texte


def test_un_code_inconnu_du_bot_s_affiche_avec_son_compte():
    inconnu = {"code": "code_futur", "sujet": {"type": "parc"}, "mesures": {}}

    texte = handlers_sante.formater_sante(_corps([inconnu, inconnu, inconnu]))

    assert "code_futur" in texte and "3" in texte
    assert "Rien à signaler" not in texte


def _borne(rsc: str, *dates_bornes: str, dernier_releve_contrat: str | None = None) -> dict:
    return {
        "code": "borne_manquante",
        "sujet": {"type": "contrat_mois", "ref_situation_contractuelle": rsc, "mois": "2026-11-01"},
        "mesures": {
            "dates_bornes": list(dates_bornes),
            "dernier_releve_contrat": dernier_releve_contrat,
            "dernier_releve_r64_parc": "2026-11-28",
            "dernier_releve_r151_parc": "2026-11-29",
        },
    }


def test_bornes_manquantes_groupees_par_date_gros_groupe_resume_petit_groupe_liste():
    """Un gros groupe sur le 1er du mois suivant = flux pas encore reçu ; une borne ancienne = cas isolés."""
    gros = [_borne(f"RSC-GROS-{i:02d}", "2026-12-01") for i in range(30)]
    isoles = [_borne("RSC-ISOLE-A", "2026-11-01"), _borne("RSC-ISOLE-B", "2026-11-01")]

    texte = handlers_sante.formater_sante(_corps(gros + isoles))

    assert "borne_manquante</b> : 32" in texte
    assert "2026-12-01" in texte and "30" in texte
    assert "R64 parc 2026-11-28" in texte and "R151 parc 2026-11-29" in texte, "dates reçues sur le parc"
    assert "RSC-GROS-" not in texte, "un gros groupe n'est pas listé"
    assert "RSC-ISOLE-A" in texte and "RSC-ISOLE-B" in texte


def test_un_contrat_aux_deux_bornes_manquantes_compte_dans_chaque_groupe_avec_son_dernier_releve():
    texte = handlers_sante.formater_sante(
        _corps(
            [
                _borne("RSC-1", "2026-11-01", "2026-12-01", dernier_releve_contrat="2026-10-01"),
                _borne("RSC-2", "2026-12-01"),
            ]
        )
    )

    assert "borne_manquante</b> : 2" in texte, "le compte reste par contrat"
    assert "borne 2026-11-01 : <code>RSC-1</code> (dernier relevé 2026-10-01)" in texte
    assert "borne 2026-12-01 : <code>RSC-1</code> (dernier relevé 2026-10-01), <code>RSC-2</code>\n" in texte + "\n"


def test_les_petits_groupes_des_autres_codes_listent_leur_sujet():
    job = {"code": "job_ingestion_en_echec", "sujet": {"type": "exploitation", "designation": "job-abc"}, "mesures": {}}
    taux = {"code": "taux_perime", "sujet": {"type": "referentiel", "designation": "TURPE"}, "mesures": {}}

    texte = handlers_sante.formater_sante(_corps([job, taux]))

    assert "job-abc" in texte and "TURPE" in texte


def _flux(flux: str, *sequences: str) -> dict:
    return {
        "code": "sequence_manquante",
        "sujet": {"type": "flux", "flux": flux},
        "mesures": {"trous": [{"cle_sequence": f"{flux}|GRD-TEST|0001", "sequences": s} for s in sequences]},
    }


def test_les_sequences_manquantes_listent_leurs_plages_par_flux_tronquees_au_dela_de_quelques_trous():
    beaucoup = [f"{i:05d}" for i in range(1, 20, 2)]

    texte = handlers_sante.formater_sante(_corps([_flux("R15", "00003-00005"), _flux("X12", *beaucoup)]))

    assert "R15" in texte and "00003-00005" in texte and "R15|GRD-TEST|0001" in texte
    assert beaucoup[0] in texte and beaucoup[-1] not in texte
    assert "7 autres" in texte


def test_les_classes_sans_cadran_listent_calendrier_classe_et_comptes_par_flux():
    classes = {
        "code": "classe_sans_cadran",
        "sujet": {"type": "flux", "flux": "R151"},
        "mesures": {
            "classes": [{"id_calendrier": "DN999999", "classe_temporelle": "INCONNU", "n_valeurs": 12, "n_pdl": 3}]
        },
    }

    texte = handlers_sante.formater_sante(_corps([classes]))

    assert "<b>classe_sans_cadran</b> : 1" in texte
    assert "R151 : <code>DN999999</code> INCONNU (12 valeurs, 3 PDL)" in texte


class FakeClient:
    def __init__(self, corps: dict | None = None, erreur: Exception | None = None):
        self._corps, self._erreur = corps, erreur

    async def get_sante(self) -> dict:
        if self._erreur:
            raise self._erreur
        return self._corps


@pytest.fixture
def sans_erp(monkeypatch):
    monkeypatch.setattr(type(settings), "get_telegram_allowed_users", lambda self: {42})
    monkeypatch.setattr(type(settings), "is_odoo_configured", property(lambda self: False))


def test_la_commande_sante_repond_sans_erp_et_figure_au_menu(monkeypatch, sans_erp):
    monkeypatch.setattr(handlers_sante, "ElectriCoreClient", lambda: FakeClient(_corps([])))
    bot = FakeBot()

    asyncio.run(handlers_sante.cmd_sante(update_commande(), contexte(bot=bot)))

    _, _, texte, _ = bot.edits[-1]
    assert "Rien à signaler" in texte
    assert "sante" in {c for c, _ in commandes_disponibles()}
    enregistrees = {
        c for hs in build_application("123:abc").handlers.values() for h in hs for c in getattr(h, "commands", ())
    }
    assert "sante" in enregistrees


def test_la_commande_sante_affiche_l_erreur_de_l_api(monkeypatch, sans_erp):
    monkeypatch.setattr(
        handlers_sante, "ElectriCoreClient", lambda: FakeClient(erreur=RuntimeError("aucune période calculée"))
    )
    bot = FakeBot()

    asyncio.run(handlers_sante.cmd_sante(update_commande(), contexte(bot=bot)))

    _, _, texte, _ = bot.edits[-1]
    assert "❌" in texte and "aucune période calculée" in texte
