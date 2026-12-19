"""Tests de l'app Kiosque « santé » (#791, ADR-0060) : la liste des signalements en clair.

Même patron que `test_app_declaration_cta.py` : helper sur transport mocké
(`httpx.MockTransport`, aucun réseau), notebook exécuté en process via
`app.run(defs=...)`, helpers stubbés. Données fictives.
"""

from __future__ import annotations

import httpx
import pytest
from electricore_kiosque import helpers, sante

_TROUS = [{"cle_sequence": "R151|GRD-TEST|0001", "sequences": "00003-00005"}]

_CLASSES = [{"id_calendrier": "DN999999", "classe_temporelle": "INCONNU", "n_valeurs": 12, "n_pdl": 3}]

_REPONSE = {
    "contract_version": 1,
    "mois": "2026-11-01",
    "signalements": [
        {
            "code": "borne_manquante",
            "sujet": {
                "type": "contrat_mois",
                "ref_situation_contractuelle": "RSC-1",
                "mois": "2026-11-01",
                "pdl": None,
                "flux": None,
                "designation": None,
            },
            "mesures": {
                "dates_bornes": ["2026-11-01", "2026-12-01"],
                "dernier_releve_contrat": "2026-10-01",
                "dernier_releve_r64_parc": "2026-11-28",
                "dernier_releve_r151_parc": "2026-11-29",
            },
        },
        {
            "code": "sequence_manquante",
            "sujet": {
                "type": "flux",
                "ref_situation_contractuelle": None,
                "mois": None,
                "pdl": None,
                "flux": "R151",
                "designation": None,
            },
            "mesures": {"trous": _TROUS},
        },
        {
            "code": "classe_sans_cadran",
            "sujet": {
                "type": "flux",
                "ref_situation_contractuelle": None,
                "mois": None,
                "pdl": None,
                "flux": "R151",
                "designation": None,
            },
            "mesures": {"classes": _CLASSES},
        },
        {
            # Code volontairement inconnu : un code futur passe tel quel.
            "code": "code_futur",
            "sujet": {"type": "parc", "designation": "parc-test"},
            "mesures": {"nb": 2},
        },
    ],
}


@pytest.fixture(autouse=True)
def _api_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KIOSQUE__API_URL", "https://kiosque.test.invalide")


def _http(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


# =============================================================================
# Helper
# =============================================================================


def test_recuperer_sante_rend_le_mois_et_une_ligne_plate_par_signalement() -> None:
    vus: list[httpx.URL] = []

    def handler(request: httpx.Request) -> httpx.Response:
        vus.append(request.url)
        return httpx.Response(200, json=_REPONSE)

    mois, lignes = helpers.recuperer_sante("cle", mois="2026-11-01", http_client=_http(handler))

    assert vus[0].path == "/sante"
    assert vus[0].params.get("mois") == "2026-11-01"
    assert mois == "2026-11-01"
    assert lignes[0]["code"] == "borne_manquante"
    assert lignes[0]["sujet"] == "contrat_mois"
    assert lignes[0]["ref_situation_contractuelle"] == "RSC-1"
    assert lignes[0]["dates_bornes"] == "2026-11-01, 2026-12-01", "liste de dates jointe : lisible et exportable"
    assert lignes[0]["dernier_releve_contrat"] == "2026-10-01"
    assert lignes[0]["dernier_releve_r151_parc"] == "2026-11-29"
    assert lignes[1]["flux"] == "R151"
    assert lignes[1]["trous"] == _TROUS
    assert (lignes[2]["code"], lignes[2]["flux"], lignes[2]["classes"]) == ("classe_sans_cadran", "R151", _CLASSES)
    assert (lignes[3]["code"], lignes[3]["designation"], lignes[3]["nb"]) == ("code_futur", "parc-test", 2)
    # Colonnes communes à toutes les lignes (table plate) : absent → None.
    assert lignes[0].keys() == lignes[1].keys() == lignes[2].keys() == lignes[3].keys()
    assert lignes[1]["dates_bornes"] is None


# =============================================================================
# Notebook
# =============================================================================

_LIGNES = [
    {"code": "borne_manquante", "sujet": "contrat_mois", "ref_situation_contractuelle": "RSC-1", "flux": None},
    {"code": "sequence_manquante", "sujet": "flux", "ref_situation_contractuelle": None, "flux": "R151"},
    {"code": "classe_sans_cadran", "sujet": "flux", "ref_situation_contractuelle": None, "flux": "R151"},
]


class _FakeWidget:
    """Stand-in pour un widget `mo.ui.*` : seule sa `.value` compte pour le notebook."""

    def __init__(self, value: object) -> None:
        self.value = value


def _rendu(monkeypatch: pytest.MonkeyPatch, *, lignes=_LIGNES, **defs: object) -> str:
    monkeypatch.setattr(helpers, "recuperer_sante", lambda cle, **kw: ("2026-11-01", lignes))
    sorties, _ = sante.app.run(defs={"cle": _FakeWidget("une-cle"), **defs})
    return sorties[-1].text


def test_notebook_affiche_les_signalements_du_mois(monkeypatch: pytest.MonkeyPatch) -> None:
    texte = _rendu(monkeypatch)

    assert "2026-11-01" in texte
    assert "borne_manquante" in texte
    assert "RSC-1" in texte
    assert "sequence_manquante" in texte
    assert "classe_sans_cadran" in texte


def test_notebook_rien_a_signaler(monkeypatch: pytest.MonkeyPatch) -> None:
    texte = _rendu(monkeypatch, lignes=[])

    assert "Rien à signaler" in texte
    assert "2026-11-01" in texte


def test_notebook_filtre_par_sujet(monkeypatch: pytest.MonkeyPatch) -> None:
    texte = _rendu(monkeypatch, filtre_sujet=_FakeWidget("flux"))

    assert "sequence_manquante" in texte
    assert "borne_manquante" not in texte


def test_notebook_filtre_par_code(monkeypatch: pytest.MonkeyPatch) -> None:
    texte = _rendu(monkeypatch, filtre_code=_FakeWidget("classe_sans_cadran"))

    assert "classe_sans_cadran" in texte
    assert "sequence_manquante" not in texte
    assert "borne_manquante" not in texte


def test_notebook_demande_le_mois_choisi(monkeypatch: pytest.MonkeyPatch) -> None:
    demandes: list = []

    def _recuperer(cle: str, **kw: object):
        demandes.append(kw.get("mois"))
        return "2026-10-01", _LIGNES

    monkeypatch.setattr(helpers, "recuperer_sante", _recuperer)
    sante.app.run(defs={"cle": _FakeWidget("une-cle"), "choix_mois": _FakeWidget("2026-10-01")})

    assert demandes == ["2026-10-01"]


def test_notebook_par_defaut_demande_le_dernier_mois_disponible(monkeypatch: pytest.MonkeyPatch) -> None:
    demandes: list = []

    def _recuperer(cle: str, **kw: object):
        demandes.append(kw.get("mois"))
        return "2026-11-01", _LIGNES

    monkeypatch.setattr(helpers, "recuperer_sante", _recuperer)
    sante.app.run(defs={"cle": _FakeWidget("une-cle")})

    assert demandes == [None]


@pytest.mark.parametrize(
    "erreur",
    [helpers.CleApiRefusee(), helpers.ServiceIndisponible("Ingestion en cours côté serveur — réessaie.")],
)
def test_notebook_erreurs_affichees_sans_traceback(monkeypatch: pytest.MonkeyPatch, erreur: Exception) -> None:
    def _lever(cle: str, **kw: object):
        raise erreur

    monkeypatch.setattr(helpers, "recuperer_sante", _lever)
    sorties, _ = sante.app.run(defs={"cle": _FakeWidget("une-cle")})

    assert str(erreur) in sorties[-1].text
    assert "Traceback" not in sorties[-1].text


def test_notebook_sans_cle_attend() -> None:
    sorties, _ = sante.app.run(defs={"cle": _FakeWidget("")})
    assert "En attente d'une clé API" in sorties[-1].text


def test_notebook_api_url_manquante(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KIOSQUE__API_URL", raising=False)
    sorties, _ = sante.app.run(defs={"cle": _FakeWidget("une-cle")})
    assert "KIOSQUE__API_URL manquante" in sorties[-1].text


def test_notebook_la_liste_affichee_s_exporte(monkeypatch: pytest.MonkeyPatch) -> None:
    """Export = bouton de téléchargement natif de `mo.ui.table` (CSV…), comme l'app `exports`."""
    texte = _rendu(monkeypatch, filtre_code=_FakeWidget("borne_manquante"))

    assert "data-show-download='true'" in texte
