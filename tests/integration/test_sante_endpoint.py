"""`GET /sante` : les signalements du mois, recalculés à chaque appel (#786, ADR-0060).

Le seam est `sante_service._charger` (les lectures DuckDB). Les périodes d'énergie sortent du
vrai `pipeline_energie`, nourri d'une *Chronologie des relevés* à la forme du mart dbt : une
borne de facturation sans relevé apparié y est une ligne `releve_manquant`, sans index.
"""

import datetime as dt
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from electricore_client import ElectricoreClient
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.api.services import sante_service
from electricore.core.builds.contexte_mensuel import ContexteMensuel
from electricore.core.models.cadrans import CADRANS, col_index
from electricore.core.pipelines.energie import pipeline_energie

PARIS = ZoneInfo("Europe/Paris")
MOIS = dt.date(2026, 11, 1)
# Bornes de facturation : le mois d'avant, puis les deux bornes de novembre.
BORNES = [dt.datetime(2026, m, 1, tzinfo=PARIS) for m in (10, 11, 12)]
DATES = {
    "flux_R151": dt.datetime(2026, 11, 28, tzinfo=PARIS),
    "flux_R64": dt.datetime(2026, 11, 20, tzinfo=PARIS),
    "flux_C15": dt.datetime(2026, 12, 2, tzinfo=PARIS),
}


def _contrat(rsc: str, *, niveau: str = "2", recus: tuple[bool, bool, bool] = (True, True, True)) -> pl.DataFrame:
    """Les trois bornes d'un contrat ; `recus` dit lesquelles ont un relevé apparié."""
    return pl.DataFrame(
        {
            "pdl": [f"PDL-{rsc}"] * 3,
            "ref_situation_contractuelle": [rsc] * 3,
            "formule_tarifaire_acheminement": ["BTINFCU4"] * 3,
            "niveau_ouverture_services": [niveau] * 3,
            "date_releve": BORNES,
            "ordre_index": [False] * 3,
            "source": ["flux_R151" if recu else None for recu in recus],
            "releve_id": [f"{rsc}-{i}" if recu else None for i, recu in enumerate(recus)],
            "nature_index": ["réel" if recu else None for recu in recus],
            "evenement_declencheur": [None] * 3,
            "id_calendrier_distributeur": ["DI000001" if recu else None for recu in recus],
            "releve_manquant": [not recu for recu in recus],
            **{
                col_index(c): [100 * (i + 1) if recu and c == "base" else None for i, recu in enumerate(recus)]
                for c in CADRANS
            },
        },
        schema_overrides={
            "date_releve": pl.Datetime("us", "Europe/Paris"),
            "source": pl.Utf8,
            "releve_id": pl.Utf8,
            "nature_index": pl.Utf8,
            "evenement_declencheur": pl.Utf8,
            "id_calendrier_distributeur": pl.Utf8,
            **{col_index(c): pl.Int64 for c in CADRANS},
        },
    )


def _audit(*lignes: tuple[str, str | None, str, str]) -> pl.DataFrame:
    """Lignes de la vue `audit_sequences` : (flux, cle_sequence, type_anomalie, seq_ou_plage)."""
    return pl.DataFrame(lignes, schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"], orient="row")


# Une séquence ouverte a toujours une queue : c'est l'état sain d'un flux, pas un trou.
AUDIT_SAIN = _audit(("C15", "C15|GRD-F139|0327", "queue_inverifiable", "00042"))


@pytest.fixture
def brancher(monkeypatch):
    def _brancher(*contrats: pl.DataFrame, dates=DATES, audit=AUDIT_SAIN):
        vide = pl.LazyFrame()
        contexte = ContexteMensuel(
            mois=MOIS.isoformat(),
            historique_enrichi=vide,
            abonnements=vide,
            energie=pipeline_energie(pl.concat(contrats).lazy()),
            releves_utilises=vide,
            facturation_mensuelle=pl.DataFrame(),
        )
        demandes: list[str | None] = []
        monkeypatch.setattr(sante_service, "_charger", lambda mois: demandes.append(mois) or (contexte, dates))
        monkeypatch.setattr(sante_service, "_audit_sequences", lambda: audit)
        return demandes

    return _brancher


@pytest.fixture
def http():
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def client(http) -> ElectricoreClient:
    return ElectricoreClient(url=str(http.base_url), api_key="test-key", http_client=http)


def test_communicant_a_borne_manquante_signale(http, brancher):
    """Lissé ou non : le lissage vit dans l'ERP, la base ne le connaît pas, donc rien ne l'exclut."""
    brancher(_contrat("RSC-1", recus=(True, True, False)), _contrat("RSC-2"))
    reponse = http.get("/sante")

    assert reponse.status_code == 200
    assert reponse.json() == {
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
                },
                "mesures": {
                    "date_borne": "2026-12-01",
                    "dernier_releve_r64": "2026-11-20",
                    "dernier_releve_r151": "2026-11-28",
                },
            }
        ],
    }


def test_non_communicant_non_signale(client, brancher):
    brancher(_contrat("RSC-1", niveau="0", recus=(True, True, False)))
    assert client.sante().signalements == []


def test_mois_sain_rend_une_liste_vide(client, brancher):
    brancher(_contrat("RSC-1"), _contrat("RSC-2"))
    sante = client.sante()
    assert (sante.mois, sante.signalements) == (MOIS, [])


def test_un_signalement_par_contrat_date_de_la_premiere_borne_manquante(client, brancher):
    brancher(
        _contrat("RSC-1", recus=(True, False, True)),
        _contrat("RSC-2", recus=(True, False, False)),
        _contrat("RSC-3", recus=(True, True, False)),
    )
    signalements = client.sante().signalements
    assert [(s.sujet.ref_situation_contractuelle, s.mesures["date_borne"]) for s in signalements] == [
        ("RSC-1", "2026-11-01"),
        ("RSC-2", "2026-11-01"),
        ("RSC-3", "2026-12-01"),
    ]


def test_borne_manquante_d_un_autre_mois_non_signalee(client, brancher):
    brancher(_contrat("RSC-1", recus=(False, True, True)))
    assert client.sante().signalements == []


def test_source_jamais_recue_rend_une_date_nulle(client, brancher):
    brancher(_contrat("RSC-1", recus=(True, True, False)), dates={})
    mesures = client.sante().signalements[0].mesures
    assert (mesures["dernier_releve_r64"], mesures["dernier_releve_r151"]) == (None, None)


def test_filtres_par_sujet_et_par_code(client, brancher):
    brancher(_contrat("RSC-1", recus=(True, True, False)))
    assert len(client.sante(sujet="contrat_mois", code="borne_manquante").signalements) == 1
    assert client.sante(sujet="flux").signalements == []
    assert client.sante(code="autre_code").signalements == []


def test_mois_demande_ramene_au_premier_du_mois_sinon_dernier_disponible(client, brancher):
    demandes = brancher(_contrat("RSC-1"))
    client.sante()
    client.sante(mois="2026-11-15")
    assert demandes == [None, "2026-11-01"]


@pytest.mark.parametrize("params", [{"sujet": "humeur"}, {"mois": "novembre"}])
def test_filtre_invalide_refuse(http, brancher, params):
    brancher(_contrat("RSC-1"))
    assert http.get("/sante", params=params).status_code == 422


def test_hors_legacy_et_versionne(http, brancher):
    brancher(_contrat("RSC-1"))
    assert http.get("/sante").headers["X-Contract-Version"] == "1"
    assert app.openapi()["paths"]["/sante"]["get"]["tags"] == ["sante"]


def test_refuse_sans_api_key():
    assert TestClient(app).get("/sante").status_code == 401


def test_trou_de_sequence_signale_sur_le_flux(http, brancher):
    brancher(
        _contrat("RSC-1"),
        audit=_audit(
            ("C15", "C15|GRD-F139|0327", "queue_inverifiable", "00042"),
            ("R15", "R15|GRD-F139|0321", "trou", "00003-00005"),
            ("R15", "R15|GRD-F139|0321", "queue_inverifiable", "00009"),
        ),
    )
    assert http.get("/sante", params={"sujet": "flux"}).json()["signalements"] == [
        {
            "code": "sequence_manquante",
            "sujet": {"type": "flux", "ref_situation_contractuelle": None, "mois": None, "pdl": None, "flux": "R15"},
            "mesures": {"trous": [{"cle_sequence": "R15|GRD-F139|0321", "sequences": "00003-00005"}]},
        }
    ]


def test_plusieurs_trous_d_un_flux_en_un_seul_signalement(client, brancher):
    """Identité (code, sujet) : un flux n'a qu'un signalement, qui liste ses trous."""
    brancher(
        _contrat("RSC-1"),
        audit=_audit(
            ("X13", "X13|17X000001117366M", "trou", "00411"),
            ("X12", "X12|17X000001117366M", "trou", "00409"),
            ("X12", "X12|17X000001117366M", "trou", "00181"),
        ),
    )
    signalements = client.sante(sujet="flux").signalements
    assert [(s.sujet.flux, [t["sequences"] for t in s.mesures["trous"]]) for s in signalements] == [
        ("X12", ["00181", "00409"]),
        ("X13", ["00411"]),
    ]


def test_trou_de_sequence_rendu_quel_que_soit_le_mois_hors_filtre_contrat(client, brancher):
    brancher(_contrat("RSC-1", recus=(True, True, False)), audit=_audit(("C15", "C15|A|B", "trou", "00007")))
    assert [s.code for s in client.sante(mois="2026-11-15").signalements] == ["borne_manquante", "sequence_manquante"]
    assert [s.code for s in client.sante(sujet="contrat_mois").signalements] == ["borne_manquante"]
