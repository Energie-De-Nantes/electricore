"""`GET /sante` : les signalements du mois, recalculés à chaque appel (#786, ADR-0060).

Le seam est `sante_service._charger` (les lectures DuckDB). Les périodes d'énergie sortent du
vrai `pipeline_energie`, nourri d'une *Chronologie des relevés* à la forme du mart dbt : une
borne de facturation sans relevé apparié y est une ligne `releve_manquant`, sans index.
"""

import dataclasses
import datetime as dt
from collections import OrderedDict
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from electricore_client import ElectricoreClient
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.api.services import ingestion_service, sante_service
from electricore.core import peremption
from electricore.core.builds import contexte_mensuel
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
# Dernier relevé reçu par contrat (RSC-1 seulement) : les autres n'en ont aucun.
DERNIERS = {"RSC-1": dt.datetime(2026, 11, 1, tzinfo=PARIS)}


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


def _mesures(*lignes: tuple[str, str, str, str, str, str | None, int | None]) -> pl.DataFrame:
    """Lignes du mart `mesures_par_classe` : (flux, pdl, cote, id_calendrier, classe_temporelle, cadran, valeur)."""
    return pl.DataFrame(
        lignes,
        schema={
            "flux": pl.Utf8,
            "pdl": pl.Utf8,
            "cote": pl.Utf8,
            "id_calendrier": pl.Utf8,
            "classe_temporelle": pl.Utf8,
            "cadran": pl.Utf8,
            "valeur": pl.Int64,
        },
        orient="row",
    )


# Toutes les classes ont un cadran côté distributeur ; le fournisseur a les siennes, non comptées.
MESURES_SAINES = _mesures(
    ("R151", "99000000000001", "distributeur", "DI000001", "BASE", "base", 1200),
    ("R151", "99000000000001", "fournisseur", "FC000001", "HPSEM", None, 800),
)


@pytest.fixture
def brancher(monkeypatch):
    def _brancher(*contrats: pl.DataFrame, dates=DATES, derniers=DERNIERS, audit=AUDIT_SAIN, mesures=MESURES_SAINES):
        vide = pl.LazyFrame()
        contexte = ContexteMensuel(
            mois=MOIS.isoformat(),
            historique_enrichi=vide,
            abonnements=vide,
            energie=pipeline_energie(pl.concat(contrats).lazy()),
            releves_utilises=vide,
            # Une méta-période en novembre : seul mois calculé.
            facturation_mensuelle=pl.DataFrame({"debut": [BORNES[1]]}),
        )
        demandes: list[str | None] = []

        def _charger(mois):
            demandes.append(mois)
            return dataclasses.replace(contexte, mois=mois or MOIS.isoformat()), dates, derniers

        monkeypatch.setattr(sante_service, "_charger", _charger)
        monkeypatch.setattr(sante_service, "_audit_sequences", lambda: audit)
        monkeypatch.setattr(sante_service, "_mesures_sans_cadran", lambda: mesures)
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
                    "designation": None,
                },
                "mesures": {
                    "dates_bornes": ["2026-12-01"],
                    "dernier_releve_contrat": "2026-11-01",
                    "dernier_releve_r64_parc": "2026-11-20",
                    "dernier_releve_r151_parc": "2026-11-28",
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


def test_un_signalement_par_contrat_avec_toutes_ses_bornes_manquantes(client, brancher):
    brancher(
        _contrat("RSC-1", recus=(True, False, True)),
        _contrat("RSC-2", recus=(True, False, False)),
        _contrat("RSC-3", recus=(True, True, False)),
    )
    signalements = client.sante().signalements
    assert [(s.sujet.ref_situation_contractuelle, s.mesures["dates_bornes"]) for s in signalements] == [
        ("RSC-1", ["2026-11-01"]),
        ("RSC-2", ["2026-11-01", "2026-12-01"]),
        ("RSC-3", ["2026-12-01"]),
    ]


def test_borne_manquante_d_un_autre_mois_non_signalee(client, brancher):
    brancher(_contrat("RSC-1", recus=(False, True, True)))
    assert client.sante().signalements == []


def test_source_ou_contrat_jamais_recu_rend_une_date_nulle(client, brancher):
    brancher(_contrat("RSC-1", recus=(True, True, False)), dates={}, derniers={})
    mesures = client.sante().signalements[0].mesures
    assert (mesures["dernier_releve_r64_parc"], mesures["dernier_releve_r151_parc"]) == (None, None)
    assert mesures["dernier_releve_contrat"] is None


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


# --- Exploitation : jobs d'ingestion en échec (#789) ---


@pytest.fixture(autouse=True)
def registre_des_jobs(monkeypatch) -> OrderedDict:
    """Registre des jobs vide : chaque test part sans job, quel que soit l'ordre des tests."""
    registre = OrderedDict()
    monkeypatch.setattr(ingestion_service, "_jobs", registre)
    return registre


@pytest.fixture
def jobs(registre_des_jobs):
    """Ajoute un job au registre."""
    registre = registre_des_jobs

    def _job(id: str, status: str, error: str | None = None) -> None:
        registre[id] = ingestion_service.JobIngestion(
            id=id,
            mode="all",
            status=ingestion_service.StatutIngestion(status),
            started_at=dt.datetime(2026, 12, 3, 5, 30),
            error=error,
        )

    return _job


def test_job_en_echec_signale(http, brancher, jobs):
    brancher(_contrat("RSC-1"))
    jobs("job-1", "failed", error="début\n" + "x" * 2000 + "\nboom")

    signalements = http.get("/sante", params={"code": "job_ingestion_en_echec"}).json()["signalements"]

    assert len(signalements) == 1
    s = signalements[0]
    assert s["sujet"]["type"] == "exploitation"
    assert s["mesures"]["job_id"] == "job-1"
    assert s["mesures"]["mode"] == "all"
    assert s["mesures"]["date"] == "2026-12-03T05:30:00"
    assert s["mesures"]["erreur"].endswith("boom")
    assert len(s["mesures"]["erreur"]) == 1000


def test_seuls_les_jobs_en_echec_signales_chacun_son_sujet(client, brancher, jobs):
    brancher(_contrat("RSC-1"))
    jobs("job-1", "failed", error="boom")
    jobs("job-2", "completed")
    jobs("job-3", "running")
    jobs("job-4", "failed", error="paf")

    signalements = client.sante(sujet="exploitation").signalements

    assert [(s.code, s.sujet.designation) for s in signalements] == [
        ("job_ingestion_en_echec", "job-1"),
        ("job_ingestion_en_echec", "job-4"),
    ]


# --- Référentiel : taux régulés présumés périmés (#789) ---


@pytest.fixture(autouse=True)
def registres_des_taux(monkeypatch):
    """Dernière entrée en vigueur par taxe, à la place des CSV versionnés.

    Par défaut tous à jour (entrés en vigueur aujourd'hui) : le verdict ne dépend pas de la
    date où tourne la suite.
    """

    def _poser(derniers_starts: dict[str, dt.date]) -> None:
        monkeypatch.setattr(peremption, "_derniers_starts_des_csv", lambda: derniers_starts)

    _poser(dict.fromkeys(("TURPE", "Accise", "CTA"), dt.date.today()))
    return _poser


@pytest.mark.parametrize("dernier_start", [dt.date(2000, 1, 1), dt.date.today()])
def test_taux_perime_dans_les_memes_cas_que_la_peremption_des_taxes(http, brancher, registres_des_taux, dernier_start):
    brancher(_contrat("RSC-1"))
    registres_des_taux({"TURPE": dernier_start, "Accise": dernier_start, "CTA": dernier_start})

    attendus = http.get("/taxes/peremption").json()
    signalements = http.get("/sante", params={"sujet": "referentiel"}).json()["signalements"]

    assert [(s["code"], s["sujet"]["designation"], s["mesures"]) for s in signalements] == [
        (
            "taux_perime",
            a["taxe"],
            {
                "taxe": a["taxe"],
                "attendu_depuis": a["attendu_depuis"],
                "dernier_start": a["dernier_start"],
                "consigne": a["consigne"],
            },
        )
        for a in attendus
    ]
    assert len(attendus) == (2 if dernier_start.year == 2000 else 0)


# --- Les trois familles ensemble (#789) ---


def test_filtre_par_sujet_separe_les_familles(client, brancher, jobs, registres_des_taux):
    brancher(_contrat("RSC-1", recus=(True, True, False)))
    jobs("job-1", "failed", error="boom")
    registres_des_taux({"TURPE": dt.date(2000, 1, 1)})

    def codes(**filtres) -> list[str]:
        return [s.code for s in client.sante(**filtres).signalements]

    assert codes() == ["borne_manquante", "job_ingestion_en_echec", "taux_perime"]
    assert codes(sujet="contrat_mois") == ["borne_manquante"]
    assert codes(sujet="exploitation") == ["job_ingestion_en_echec"]
    assert codes(sujet="referentiel") == ["taux_perime"]
    assert codes(code="taux_perime") == ["taux_perime"]


def test_exploitation_et_referentiel_rendus_quel_que_soit_le_mois(client, brancher, jobs, registres_des_taux):
    brancher(_contrat("RSC-1"))
    jobs("job-1", "failed", error="boom")
    registres_des_taux({"TURPE": dt.date(2000, 1, 1)})

    assert [s.code for s in client.sante(mois="2026-11-15").signalements] == ["job_ingestion_en_echec", "taux_perime"]
    assert [s.code for s in client.sante(mois="2020-01-01", sujet="exploitation").signalements] == [
        "job_ingestion_en_echec"
    ]


@pytest.mark.parametrize("mois", ["2020-01-01", "2026-12-01", "2027-06-01"])
def test_un_mois_sans_periode_calculee_est_un_503_pas_rien_a_signaler(http, brancher, mois):
    """Antérieur aux données, courant ou futur : un mois sans période n'est pas un mois sain."""
    brancher(_contrat("RSC-1"))

    reponse = http.get("/sante", params={"mois": mois})

    assert reponse.status_code == 503
    assert reponse.headers["X-Error-Kind"] == "precondition"
    assert "aucune période calculée pour ce mois" in reponse.json()["detail"]


# --- Sujets qui ne dépendent pas du mois : pas de contexte calculé (#789) ---


@pytest.fixture
def base_sans_periode(monkeypatch):
    """Le chargement du contexte échoue s'il est appelé : instance neuve, aucune période."""

    def _charger(mois):
        raise AssertionError("le contexte du mois ne doit pas être chargé")

    monkeypatch.setattr(sante_service, "_charger", _charger)
    monkeypatch.setattr(sante_service, "_mesures_sans_cadran", lambda: MESURES_SAINES)


def test_exploitation_repond_sans_charger_le_contexte(http, base_sans_periode, jobs):
    jobs("job-1", "failed", error="première ingestion ratée")

    reponse = http.get("/sante", params={"sujet": "exploitation"})

    assert reponse.status_code == 200
    assert reponse.json()["mois"] is None
    assert [s["code"] for s in reponse.json()["signalements"]] == ["job_ingestion_en_echec"]


def test_referentiel_repond_sans_charger_le_contexte(client, base_sans_periode, registres_des_taux):
    registres_des_taux({"Accise": dt.date(2000, 1, 1)})

    sante = client.sante(sujet="referentiel")

    assert sante.mois is None
    assert [(s.code, s.sujet.designation) for s in sante.signalements] == [("taux_perime", "Accise")]


def test_flux_repond_sans_charger_le_contexte(http, base_sans_periode, monkeypatch):
    monkeypatch.setattr(sante_service, "_audit_sequences", lambda: _audit(("R15", "R15|A|B", "trou", "00007")))

    reponse = http.get("/sante", params={"sujet": "flux"})

    assert reponse.status_code == 200
    assert reponse.json()["mois"] is None
    assert [s["code"] for s in reponse.json()["signalements"]] == ["sequence_manquante"]


def test_sans_filtre_une_base_sans_periode_reste_un_503(http, monkeypatch, jobs):
    """Base sans aucune période : `charger()` lève, le handler central rend un 503 `precondition` (#832)."""
    sans_periode = pl.LazyFrame({"debut": pl.Series([], dtype=pl.Datetime("us", "Europe/Paris"))})
    vide = pl.LazyFrame()
    monkeypatch.setattr(
        contexte_mensuel, "_composer", lambda spine, chronologie, horizon: (vide,) * 4 + (sans_periode,)
    )
    monkeypatch.setattr(
        sante_service, "contexte_du_mois", lambda mois=None: contexte_mensuel.charger(vide, vide, mois=mois)
    )
    monkeypatch.setattr(sante_service, "_lectures", lambda: ({}, {}))
    jobs("job-1", "failed", error="boom")

    for params in ({}, {"sujet": "contrat_mois"}):
        reponse = http.get("/sante", params=params)
        assert reponse.status_code == 503
        assert reponse.headers["X-Error-Kind"] == "precondition"
        assert "aucune période calculée" in reponse.json()["detail"]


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
            "sujet": {
                "type": "flux",
                "ref_situation_contractuelle": None,
                "mois": None,
                "pdl": None,
                "flux": "R15",
                "designation": None,
            },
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


def test_classe_distributeur_sans_cadran_signalee_sur_le_flux(http, brancher):
    """#814 : une classe distributeur sans correspondance (calendrier inconnu) → un signalement
    par flux, avec ses comptes ; la classe fournisseur sans cadran n'est pas comptée."""
    brancher(
        _contrat("RSC-1"),
        mesures=_mesures(
            ("R151", "99000000000001", "distributeur", "DN999999", "INCONNU", None, 300),
            ("R151", "99000000000002", "distributeur", "DN999999", "INCONNU", None, 40),
            ("R151", "99000000000002", "fournisseur", "FC000001", "HCWE", None, 20),
        ),
    )
    assert http.get("/sante", params={"code": "classe_sans_cadran"}).json()["signalements"] == [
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
            "mesures": {
                "classes": [{"id_calendrier": "DN999999", "classe_temporelle": "INCONNU", "n_valeurs": 2, "n_pdl": 2}]
            },
        }
    ]
    assert [s["code"] for s in http.get("/sante", params={"sujet": "flux"}).json()["signalements"]] == [
        "classe_sans_cadran"
    ]
