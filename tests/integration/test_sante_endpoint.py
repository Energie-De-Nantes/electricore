"""`GET /sante` : les signalements du mois, recalculés à chaque appel (#786, ADR-0060).

Le seul seam est `sante_service._lire` : il rend les `Lectures` demandées (#833). Les périodes d'énergie sortent du
vrai `pipeline_energie`, nourri d'une *Chronologie des relevés* à la forme du mart dbt : une
borne de facturation sans relevé apparié y est une ligne `releve_manquant`, sans index.
"""

import dataclasses
import datetime as dt
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from electricore_client import ElectricoreClient
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.api.services import sante_service
from electricore.core.builds.contexte_mensuel import AucunePeriodeCalculee, ContexteMensuel
from electricore.core.models.cadrans import CADRANS, col_index
from electricore.core.pipelines.energie import pipeline_energie
from electricore.core.sante import ExecutionEnEchec, Lectures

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
# Jour de référence ; tous les taux entrés en vigueur à leur dernier jalon (1ᵉʳ août).
JOUR = dt.date(2026, 12, 20)
TAUX_A_JOUR = dict.fromkeys(("TURPE", "Accise", "CTA"), dt.date(2026, 8, 1))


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


def _echec(id: str, erreur: str | None) -> ExecutionEnEchec:
    return ExecutionEnEchec(id=id, mode="all", date=dt.datetime(2026, 12, 3, 5, 30), erreur=erreur)


@pytest.fixture
def brancher(monkeypatch):
    """Branche des `Lectures` derrière le seam ; sans contrat, la base n'a aucune période.

    Rend la liste des demandes `(lit, mois)` faites au seam.
    """

    def _brancher(
        *contrats: pl.DataFrame,
        dates=DATES,
        derniers=DERNIERS,
        audit=AUDIT_SAIN,
        mesures=MESURES_SAINES,
        executions=(),
        taux=TAUX_A_JOUR,
    ):
        vide = pl.LazyFrame()
        contexte = contrats and ContexteMensuel(
            mois=MOIS.isoformat(),
            historique_enrichi=vide,
            abonnements=vide,
            energie=pipeline_energie(pl.concat(contrats).lazy()),
            releves_utilises=vide,
            # Une méta-période en novembre : seul mois calculé.
            facturation_mensuelle=pl.DataFrame({"debut": [BORNES[1]]}),
        )
        lectures = Lectures(
            dernieres_dates=dates,
            derniers_releves=derniers,
            audit_sequences=audit,
            mesures_sans_cadran=mesures,
            executions_en_echec=list(executions),
            jour=JOUR,
            derniers_starts_taux=taux,
        )
        demandes: list[tuple[frozenset[str], str | None]] = []

        def _lire(lit, mois=None):
            demandes.append((lit, mois))
            lues = {lecture: getattr(lectures, lecture) for lecture in lit - {"contexte"}}
            if "contexte" in lit:
                if not contexte:
                    raise AucunePeriodeCalculee("aucune période calculée")
                lues["contexte"] = dataclasses.replace(contexte, mois=mois or MOIS.isoformat())
            return Lectures(**lues)

        monkeypatch.setattr(sante_service, "_lire", _lire)
        return demandes

    return _brancher


def _contexte_lu(demandes) -> bool:
    return any("contexte" in lit for lit, _ in demandes)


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
    assert [mois for lit, mois in demandes if "contexte" in lit] == [None, "2026-11-01"]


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


def test_job_en_echec_signale(http, brancher):
    brancher(_contrat("RSC-1"), executions=[_echec("job-1", "début\n" + "x" * 2000 + "\nboom")])

    signalements = http.get("/sante", params={"code": "job_ingestion_en_echec"}).json()["signalements"]

    assert len(signalements) == 1
    s = signalements[0]
    assert s["sujet"]["type"] == "exploitation"
    assert s["mesures"]["job_id"] == "job-1"
    assert s["mesures"]["mode"] == "all"
    assert s["mesures"]["date"] == "2026-12-03T05:30:00"
    assert s["mesures"]["erreur"].endswith("boom")
    assert len(s["mesures"]["erreur"]) == 1000


def test_chaque_job_en_echec_son_sujet(client, brancher):
    """Seuls les jobs en échec arrivent ici : `ingestion_service.executions_en_echec` les trie."""
    brancher(_contrat("RSC-1"), executions=[_echec("job-1", "boom"), _echec("job-4", "paf")])

    signalements = client.sante(sujet="exploitation").signalements

    assert [(s.code, s.sujet.designation) for s in signalements] == [
        ("job_ingestion_en_echec", "job-1"),
        ("job_ingestion_en_echec", "job-4"),
    ]


# --- Référentiel : taux régulés présumés périmés (#789) ---


def test_taux_perime_signale(http, brancher):
    brancher(_contrat("RSC-1"), taux={"TURPE": dt.date(2025, 8, 1), "Accise": dt.date(2026, 8, 1)})

    signalements = http.get("/sante", params={"sujet": "referentiel"}).json()["signalements"]

    assert [(s["code"], s["sujet"]["designation"], s["mesures"]) for s in signalements] == [
        (
            "taux_perime",
            "TURPE",
            {
                "taxe": "TURPE",
                "attendu_depuis": "2026-08-01",
                "dernier_start": "2025-08-01",
                "consigne": "vérifier la délibération CRE (indexation annuelle au 1ᵉʳ août)",
            },
        )
    ]


def test_taux_perime_dans_les_memes_cas_que_la_peremption_des_taxes(http):
    """Sans patch : le vrai seam ne lit, pour le référentiel, que le jour et les CSV versionnés."""
    attendus = http.get("/taxes/peremption").json()
    signalements = http.get("/sante", params={"sujet": "referentiel"}).json()["signalements"]

    assert [(s["sujet"]["designation"], s["mesures"]) for s in signalements] == [
        (a["taxe"], {k: a[k] for k in ("taxe", "attendu_depuis", "dernier_start", "consigne")}) for a in attendus
    ]


# --- Les trois familles ensemble (#789) ---


def test_filtre_par_sujet_separe_les_familles(client, brancher):
    brancher(
        _contrat("RSC-1", recus=(True, True, False)),
        executions=[_echec("job-1", "boom")],
        taux={"TURPE": dt.date(2000, 1, 1)},
    )

    def codes(**filtres) -> list[str]:
        return [s.code for s in client.sante(**filtres).signalements]

    assert codes() == ["borne_manquante", "job_ingestion_en_echec", "taux_perime"]
    assert codes(sujet="contrat_mois") == ["borne_manquante"]
    assert codes(sujet="exploitation") == ["job_ingestion_en_echec"]
    assert codes(sujet="referentiel") == ["taux_perime"]
    assert codes(code="taux_perime") == ["taux_perime"]


def test_exploitation_et_referentiel_rendus_quel_que_soit_le_mois(client, brancher):
    brancher(_contrat("RSC-1"), executions=[_echec("job-1", "boom")], taux={"TURPE": dt.date(2000, 1, 1)})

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


# Sans contrat, `brancher()` branche une base sans période : lire le contexte lèverait.


def test_exploitation_repond_sans_charger_le_contexte(http, brancher):
    demandes = brancher(executions=[_echec("job-1", "première ingestion ratée")])

    reponse = http.get("/sante", params={"sujet": "exploitation"})

    assert reponse.status_code == 200
    assert reponse.json()["mois"] is None
    assert [s["code"] for s in reponse.json()["signalements"]] == ["job_ingestion_en_echec"]
    assert demandes == [({"executions_en_echec"}, None)]


def test_referentiel_repond_sans_charger_le_contexte(client, brancher):
    demandes = brancher(taux={"Accise": dt.date(2000, 1, 1)})

    sante = client.sante(sujet="referentiel")

    assert sante.mois is None
    assert [(s.code, s.sujet.designation) for s in sante.signalements] == [("taux_perime", "Accise")]
    assert not _contexte_lu(demandes)


def test_flux_repond_sans_charger_le_contexte(http, brancher):
    demandes = brancher(audit=_audit(("R15", "R15|A|B", "trou", "00007")))

    reponse = http.get("/sante", params={"sujet": "flux"})

    assert reponse.status_code == 200
    assert reponse.json()["mois"] is None
    assert [s["code"] for s in reponse.json()["signalements"]] == ["sequence_manquante"]
    assert not _contexte_lu(demandes)


def test_sans_filtre_une_base_sans_periode_reste_un_503(http, brancher):
    """Base sans aucune période : `charger()` lève, le handler central rend un 503 `precondition` (#832)."""
    brancher(executions=[_echec("job-1", "boom")])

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
