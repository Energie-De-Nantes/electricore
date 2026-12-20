"""`POST /perimetre/etat-enedis` : l'ERP envoie ses RSC et recopie la réponse (#783, ADR-0059).

Le seam est `etat_enedis_service._charger` (les trois lectures DuckDB) ; l'état, les refus et
le transport restent réels. Le chemin complet depuis le XML est couvert par
`tests/core/loaders/test_loaders_sur_base_dbt.py`.
"""

import datetime as dt
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest
from electricore_client import ElectricoreClient, IngestionEnCours, PreconditionNonRemplie
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key
from electricore.api.services import etat_enedis_service

PARIS = ZoneInfo("Europe/Paris")
PERSONNEL = "DONNEE-PERSONNELLE"
# Dernier mois révolu.
MOIS = (dt.datetime.now(PARIS).date().replace(day=1) - dt.timedelta(days=1)).replace(day=1)


def _c15(n: int = 3) -> pl.DataFrame:
    """`n` RSC en service depuis 2025, chacune avec des champs personnels que rien ne doit servir."""
    return pl.DataFrame(
        {
            "ref_situation_contractuelle": [f"RSC-{i}" for i in range(n)],
            "pdl": [f"PDL-{i}" for i in range(n)],
            "date_evenement": [dt.datetime(2025, 1, 10, 0, 1, tzinfo=PARIS)] * n,
            "evenement_declencheur": ["MES"] * n,
            "formule_tarifaire_fournisseur": ["hp_hc"] * n,
            "puissance_souscrite_kva": [6.0] * n,
            "niveau_ouverture_services": ["2"] * n,
            "segment_clientele": ["C5"] * n,
            "type_compteur": ["CCB"] * n,
            "num_compteur": ["C1"] * n,
            "ref_demandeur": ["REF-1"] * n,
            "code_postal": ["00000"] * n,
            **{c: [PERSONNEL] * n for c in ("nom", "prenom", "email", "telephone", "rue", "commune", "raison_sociale")},
        }
    )


def _facturation(n: int = 3, incalculables: int = 1) -> pl.DataFrame:
    debut = dt.datetime(MOIS.year, MOIS.month, 1, tzinfo=PARIS)
    return pl.DataFrame(
        {
            "ref_situation_contractuelle": [f"RSC-{i}" for i in range(n)],
            "debut": [debut] * n,
            "statut_communication": ["communicante"] * n,
            "qualite": ["incalculable"] * incalculables + ["réelle"] * (n - incalculables),
        }
    )


DATES = {
    "flux_R151": dt.datetime(2026, 6, 7, tzinfo=PARIS),
    "flux_R64": dt.datetime(2026, 6, 1, tzinfo=PARIS),
    "flux_C15": dt.datetime(2026, 6, 7, tzinfo=PARIS),
}


@pytest.fixture
def brancher(monkeypatch):
    def _brancher(c15=None, facturation=None, dates=DATES):
        charge = (_c15() if c15 is None else c15, _facturation() if facturation is None else facturation, dates)
        monkeypatch.setattr(etat_enedis_service, "_charger", lambda mois, horizon: charge)

    return _brancher


@pytest.fixture
def http():
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def client(http) -> ElectricoreClient:
    return ElectricoreClient(url=str(http.base_url), api_key="test-key", http_client=http)


def test_un_appel_rend_contrats_points_sans_contrat_et_mois(http, brancher):
    brancher()
    reponse = http.post("/perimetre/etat-enedis", json={"rsc": ["RSC-0", "RSC-1", "INCONNUE"]})

    assert reponse.status_code == 200
    assert reponse.headers["X-Contract-Version"] == "1"
    corps = reponse.json()
    assert corps["contract_version"] == 1
    assert [(c["ref_situation_contractuelle"], c["connue"]) for c in corps["contrats"]] == [
        ("RSC-0", True),
        ("RSC-1", True),
        ("INCONNUE", False),
    ]
    assert corps["points_sans_contrat"] == [
        {
            "ref_situation_contractuelle": "RSC-2",
            "pdl": "PDL-2",
            "date_entree": "2025-01-10",
            "evenement_entree": "MES",
            "ref_demandeur": "REF-1",
            "code_postal": "00000",
        }
    ]
    # RSC-2, non citée, ne compte pas dans l'état du mois de l'appelant.
    assert corps["mois"] == {
        "mois": MOIS.isoformat(),
        "nb_communicants": 2,
        "nb_incalculables": 1,
        "part_incalculable": 0.5,
        "dernier_releve_r151": "2026-06-07",
        "dernier_releve_r64": "2026-06-01",
    }


def test_aucune_donnee_personnelle_ne_sort(http, brancher):
    """Liste blanche : tout champ ajouté à la réponse doit l'être ici, en connaissance de cause."""
    brancher()
    reponse = http.post("/perimetre/etat-enedis", json={"rsc": ["RSC-0"]})

    assert PERSONNEL not in reponse.text
    corps = reponse.json()
    assert set(corps) == {"contract_version", "contrats", "points_sans_contrat", "mois"}
    assert set(corps["contrats"][0]) == {
        "ref_situation_contractuelle",
        "connue",
        "pdl",
        "puissance_souscrite_kva",
        "date_changement_puissance",
        "formule_tarifaire_fournisseur",
        "date_changement_formule_fournisseur",
        "date_entree",
        "date_sortie",
        "evenement_sortie",
        "segment_clientele",
        "type_compteur",
        "num_compteur",
        "statut_communication",
    }
    assert set(corps["points_sans_contrat"][0]) == {
        "ref_situation_contractuelle",
        "pdl",
        "date_entree",
        "evenement_entree",
        "ref_demandeur",
        "code_postal",
    }


def test_plusieurs_milliers_de_contrats_en_un_appel(client, brancher):
    n = 6000
    brancher(c15=_c15(n), facturation=_facturation(n, incalculables=0))
    etat = client.etat_enedis([f"RSC-{i}" for i in range(5000)])

    assert len(etat.contrats) == 5000 and all(c.connue for c in etat.contrats)
    assert len(etat.points_sans_contrat) == 1000
    assert (etat.mois.nb_communicants, etat.mois.part_incalculable) == (5000, 0.0)


def test_lot_vide_rend_tout_le_perimetre_sans_contrat(client, brancher):
    brancher()
    etat = client.etat_enedis([])
    assert etat.contrats == []
    assert len(etat.points_sans_contrat) == 3
    assert etat.mois.part_incalculable is None


@pytest.mark.parametrize(
    "charge",
    [
        {"c15": _c15(0)},
        {"c15": _c15().drop("formule_tarifaire_fournisseur")},
        {"c15": _c15().drop("code_postal")},
        {"facturation": _facturation().clear()},
    ],
    ids=["c15-vide", "sans-formule", "sans-code-postal", "mois-non-calcule"],
)
def test_base_incomplete_refusee(client, brancher, charge):
    brancher(**charge)
    with pytest.raises(PreconditionNonRemplie):
        client.etat_enedis(["RSC-0"])


@pytest.mark.parametrize("erreur", [FileNotFoundError("base"), duckdb.CatalogException("table")])
def test_base_ou_table_absente_refusee(client, monkeypatch, erreur):
    def _echoue(mois, horizon):
        raise erreur

    monkeypatch.setattr(etat_enedis_service, "_charger", _echoue)
    with pytest.raises(PreconditionNonRemplie):
        client.etat_enedis(["RSC-0"])


@pytest.mark.parametrize("etats", [[True], [False, True]], ids=["avant-la-lecture", "pendant-la-lecture"])
def test_ingestion_en_cours_refusee(client, brancher, monkeypatch, etats):
    brancher()
    suite = iter(etats)
    monkeypatch.setattr(etat_enedis_service.ingestion_service, "is_running", lambda: next(suite))
    with pytest.raises(IngestionEnCours):
        client.etat_enedis(["RSC-0"])


def test_fournisseur_entre_ce_mois_ci_n_est_pas_une_base_incomplete(client, brancher):
    """Aucun contrat le mois dernier : pas de période à calculer, et rien ne manque."""
    entree = dt.datetime.now(PARIS).replace(day=1, hour=0, minute=1, second=0, microsecond=0)
    brancher(
        c15=_c15().with_columns(pl.lit(entree).alias("date_evenement")),
        facturation=_facturation().clear(),
    )
    assert client.etat_enedis(["RSC-0"]).mois.nb_communicants == 0


def test_refuse_sans_api_key():
    assert TestClient(app).post("/perimetre/etat-enedis", json={"rsc": []}).status_code == 401
