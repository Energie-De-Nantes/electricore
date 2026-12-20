"""Tests d'intégration de `GET /facturation/meta-periodes` (ADR-0027/0043, #227/#407).

Endpoint de lecture des méta-périodes mensuelles : Odoo tire d'electricore. Depuis #407,
la réponse est un **flux JSONL** (`application/x-ndjson`, une ligne = un `PeriodeMeta`) — plus
d'enveloppe paginée. Les métadonnées (`X-Contract-Version`, `X-Mois`) sont en en-têtes, et
chaque ligne est **validée par construction d'un modèle** côté serveur. Le seam de test est
la fonction de service `meta_periodes` référencée dans le router — on court-circuite l'I/O
DuckDB, le chemin transport + sérialisation reste réel.
"""

import dataclasses
import json
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from electricore_client.models import PeriodeMeta
from fastapi.testclient import TestClient

from electricore.api.main import app
from electricore.api.security import get_current_api_key

PARIS = ZoneInfo("Europe/Paris")


@pytest.fixture
def meta_periodes_synthetiques() -> pl.DataFrame:
    """Mime la sortie projetée de `meta_periodes` (champs `PeriodeMeta` du contrat v3).

    Porte le bloc imbriqué `releves_utilises` (ADR-0038, #360) en colonne `pl.Object` :
    RSC-1 (réelle) a ses relevés bornants, RSC-2 (incalculable) a `[]`. `source_hash` est
    présent (requis par le contrat).
    """
    df = pl.DataFrame(
        {
            "ref_situation_contractuelle": ["RSC-1", "RSC-2"],
            "pdl": ["12345678901234", "12345678905678"],
            "mois_annee": ["2026-05", "2026-05"],
            "debut": [datetime(2026, 5, 1, tzinfo=PARIS), datetime(2026, 5, 1, tzinfo=PARIS)],
            "fin": [datetime(2026, 6, 1, tzinfo=PARIS), datetime(2026, 6, 1, tzinfo=PARIS)],
            "nb_jours": [31, 31],
            "puissance_moyenne_kva": [6.0, 9.0],
            "formule_tarifaire_acheminement": ["BTINFCUST", "BTINFCUST"],
            "energie_base_kwh": [None, 420.0],
            "energie_hp_kwh": [312.4, None],
            "energie_hc_kwh": [145.2, None],
            "turpe_fixe_eur": [9.13, 12.0],
            "turpe_variable_eur": [18.4, 22.0],
            "cta_eur": [1.97, 2.59],
            "taux_accise_eur_mwh": [22.5, 22.5],
            "has_changement": [False, False],
            "qualite": ["réelle", "incalculable"],
            "statut_communication": ["communicante", "non_communicante"],
            "source_hash": ["deadbeefcafe0001", "deadbeefcafe0002"],
        }
    )
    releves_utilises = [
        [
            {
                "releve_id": "a1b2c3d4e5f60718",
                "date_releve": "2026-05-01T00:00:00+02:00",
                "nature_index": "réel",
                "origine_releve": "périodique",
                "index_hp_kwh": 1000,
                "index_hc_kwh": 500,
            },
            {
                "releve_id": "1122334455667788",
                "date_releve": "2026-05-12T00:00:00+02:00",
                "nature_index": "réel",
                "origine_releve": "événementiel",
                "evenement": "MCT",
                "index_hp_kwh": 1080,
                "index_hc_kwh": 540,
            },
        ],
        [],
    ]
    return df.with_columns(pl.Series("releves_utilises", releves_utilises, dtype=pl.Object))


def _lignes(response) -> list[dict]:
    """Décode le corps JSONL en liste de dicts (une ligne = un objet)."""
    return [json.loads(ligne) for ligne in response.text.splitlines() if ligne.strip()]


def test_meta_periodes_streame_du_jsonl(monkeypatch, meta_periodes_synthetiques):
    """Tracer bullet : GET sert les méta-périodes en JSONL (`application/x-ndjson`)."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.meta_periodes.meta_periodes",
        lambda mois=None, rsc=None: ("2026-05-01", meta_periodes_synthetiques),
    )
    try:
        response = TestClient(app).get("/facturation/meta-periodes", params={"mois": "2026-05-01"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")

    lignes = _lignes(response)
    assert len(lignes) == 2
    assert lignes[0]["ref_situation_contractuelle"] == "RSC-1"
    assert lignes[0]["energie_hp_kwh"] == 312.4
    assert lignes[0]["turpe_fixe_eur"] == 9.13
    assert lignes[0]["qualite"] == "réelle"
    assert lignes[0]["statut_communication"] == "communicante"
    assert lignes[0]["source_hash"] == "deadbeefcafe0001"


def test_meta_periodes_metadonnees_en_en_tete(monkeypatch, meta_periodes_synthetiques):
    """`contract_version` et `mois` résolu remontent dans les en-têtes (plus d'enveloppe)."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.meta_periodes.meta_periodes",
        lambda mois=None, rsc=None: ("2026-05-01", meta_periodes_synthetiques),
    )
    try:
        response = TestClient(app).get("/facturation/meta-periodes")
    finally:
        app.dependency_overrides.clear()

    assert response.headers["X-Contract-Version"] == "3"
    assert response.headers["X-Mois"] == "2026-05-01"


def test_meta_periodes_lignes_valident_le_modele(monkeypatch, meta_periodes_synthetiques):
    """Chaque ligne est un `PeriodeMeta` valide (`model_validate` passe), relevés imbriqués
    compris : périodique sans événement, événementiel MCT, mois incalculable → trace vide."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    monkeypatch.setattr(
        "electricore.api.routers.meta_periodes.meta_periodes",
        lambda mois=None, rsc=None: ("2026-05-01", meta_periodes_synthetiques),
    )
    try:
        response = TestClient(app).get("/facturation/meta-periodes")
    finally:
        app.dependency_overrides.clear()

    periodes = [PeriodeMeta.model_validate(ligne) for ligne in _lignes(response)]
    p0 = periodes[0]
    assert p0.releves_utilises[0].index_hp_kwh == 1000
    assert isinstance(p0.releves_utilises[0].index_hp_kwh, int)
    assert p0.releves_utilises[0].origine_releve == "périodique"
    assert p0.releves_utilises[0].evenement is None
    assert p0.releves_utilises[1].evenement == "MCT"
    # Mois incalculable → trace vide.
    assert periodes[1].releves_utilises == []


def test_meta_periodes_ligne_hors_contrat_500_atomique(monkeypatch, meta_periodes_synthetiques):
    """Une ligne hors-contrat (champ requis retiré) fait un **500 propre** *avant* tout octet —
    pas un 200 tronqué en cours de flux (validate-then-stream, #426). Le consommateur n'applique
    alors aucune ligne et re-rejoue le mois."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    # On retire un champ requis du contrat (`source_hash`) → la validation échoue en amont.
    df_casse = meta_periodes_synthetiques.drop("source_hash")
    monkeypatch.setattr(
        "electricore.api.routers.meta_periodes.meta_periodes",
        lambda mois=None, rsc=None: ("2026-05-01", df_casse),
    )
    try:
        client = TestClient(app, raise_server_exceptions=False)
        response = client.get("/facturation/meta-periodes")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 500
    # Le flux n'a pas commencé : aucune ligne JSONL (pas de données de contrat) n'a fuité.
    assert not response.headers["content-type"].startswith("application/x-ndjson")
    assert "ref_situation_contractuelle" not in response.text


def test_meta_periodes_openapi_itemschema_3_2():
    """Découvrabilité (#455) : OpenAPI 3.2.0 documente la 200 en `application/x-ndjson` avec un
    `itemSchema` (schéma d'**une ligne** `PeriodeMeta`), au lieu d'un `application/json` implicite
    (que Swagger prend pour un JSON unique).
    """
    openapi_doc = app.openapi()
    assert openapi_doc["openapi"] == "3.2.0"
    reponse_200 = openapi_doc["paths"]["/facturation/meta-periodes"]["get"]["responses"]["200"]
    assert list(reponse_200["content"].keys()) == ["application/x-ndjson"]
    assert "ligne par ligne" in reponse_200["description"]
    item = reponse_200["content"]["application/x-ndjson"]["itemSchema"]
    # Une ligne = un objet PeriodeMeta (schéma d'objet, pas une string opaque).
    assert item["type"] == "object" and "properties" in item
    # Le modèle imbriqué `ObjetReleve` a été remonté en composant et son $ref résout.
    composants = set(openapi_doc["components"]["schemas"])
    refs = set(re.findall(r"#/components/schemas/([^\"']+)", json.dumps(item)))
    assert "ObjetReleve" in composants
    assert refs <= composants


def test_meta_periodes_refuse_sans_api_key():
    """Endpoint sécurisé : 401 sans clé."""
    response = TestClient(app).get("/facturation/meta-periodes")
    assert response.status_code == 401


def test_meta_periodes_propage_mois_et_rsc(monkeypatch, meta_periodes_synthetiques):
    """`mois` et les `rsc=` répétés atteignent le service (rsc en liste)."""
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    appels: list[tuple] = []

    def _capture(mois=None, rsc=None):
        appels.append((mois, rsc))
        return "2026-05-01", meta_periodes_synthetiques

    monkeypatch.setattr("electricore.api.routers.meta_periodes.meta_periodes", _capture)
    try:
        response = TestClient(app).get(
            "/facturation/meta-periodes",
            params={"mois": "2026-05-01", "rsc": ["RSC-1", "RSC-2"]},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert appels == [("2026-05-01", ["RSC-1", "RSC-2"])]


# --- Signalements (#787, ADR-0060) : le vrai service, seams IO seulement -------------------

NOVEMBRE, DECEMBRE = datetime(2026, 11, 1, tzinfo=PARIS), datetime(2026, 12, 1, tzinfo=PARIS)


@pytest.fixture
def brancher_contexte(monkeypatch):
    """Branche un `ContexteMensuel` de novembre 2026 derrière `/facturation/meta-periodes` et
    `/sante` ; `fin_manquante` liste les contrats communicants dont la borne du 1er décembre
    n'a pas de relevé apparié."""
    from electricore.api.services import meta_periodes_service, sante_service
    from electricore.core.builds.contexte_mensuel import ContexteMensuel
    from electricore.core.sante import Lectures

    app.dependency_overrides[get_current_api_key] = lambda: "test-key"

    def _brancher(fin_manquante: tuple[str, ...] = ()):
        rscs = ["RSC-1", "RSC-2"]
        energie = pl.LazyFrame(
            {
                "ref_situation_contractuelle": rscs,
                "debut": [NOVEMBRE] * 2,
                "fin": [DECEMBRE] * 2,
                "statut_communication": ["communicante"] * 2,
                "releve_manquant_debut": [False] * 2,
                "releve_manquant_fin": [rsc in fin_manquante for rsc in rscs],
            }
        )
        facturation = pl.DataFrame(
            {
                "ref_situation_contractuelle": rscs,
                "pdl": ["00000000000001", "00000000000002"],
                "mois_annee": ["2026-11"] * 2,
                "debut": [NOVEMBRE] * 2,
                "fin": [DECEMBRE] * 2,
                "nb_jours": [30, 30],
                "puissance_moyenne_kva": [6.0, 9.0],
                "formule_tarifaire_acheminement": ["BTINFCU4"] * 2,
                "energie_base_kwh": [120.0, 340.0],
                "energie_hp_kwh": [None, None],
                "energie_hc_kwh": [None, None],
                "energie_pointe_kwh": [None, None],
                "ventilation_hp_hc_complete": [None, None],
                "turpe_fixe_eur": [10.0, 12.0],
                "turpe_variable_eur": [5.0, 7.0],
                "has_changement": [False, False],
                "qualite": ["estimée", "réelle"],
                "statut_communication": ["communicante"] * 2,
            },
            schema_overrides={
                "energie_hp_kwh": pl.Float64,
                "energie_hc_kwh": pl.Float64,
                "energie_pointe_kwh": pl.Float64,
            },
        )
        vide = pl.LazyFrame()
        contexte = ContexteMensuel(
            mois="2026-11-01",
            historique_enrichi=vide,
            abonnements=vide,
            energie=energie,
            releves_utilises=vide,
            facturation_mensuelle=facturation,
        )
        dates = {"flux_R151": datetime(2026, 11, 28, tzinfo=PARIS)}
        c15 = pl.DataFrame(
            {
                "ref_situation_contractuelle": rscs,
                "date_evenement": [NOVEMBRE] * 2,
                "formule_tarifaire_fournisseur": ["base"] * 2,
            }
        )
        monkeypatch.setattr(
            meta_periodes_service,
            "contexte_du_mois",
            lambda mois=None: dataclasses.replace(contexte, mois=mois or contexte.mois),
        )
        monkeypatch.setattr(meta_periodes_service, "_charger_c15", lambda: c15)
        derniers = {"RSC-1": NOVEMBRE}
        lectures = Lectures(
            contexte=contexte,
            dernieres_dates=dates,
            derniers_releves=derniers,
            audit_sequences=pl.DataFrame(schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"]),
            mesures_sans_cadran=pl.DataFrame(
                schema=dict.fromkeys(("flux", "pdl", "cote", "id_calendrier", "classe_temporelle", "cadran"), pl.Utf8)
                | {"valeur": pl.Int64}
            ),
            executions_en_echec=[],
            jour=datetime(2026, 12, 20).date(),
            derniers_starts_taux={},
        )
        monkeypatch.setattr(
            sante_service, "_lire", lambda lit, mois=None: Lectures(**{lu: getattr(lectures, lu) for lu in lit})
        )
        return TestClient(app)

    yield _brancher
    app.dependency_overrides.clear()


def _par_rsc(response) -> dict[str, dict]:
    return {ligne["ref_situation_contractuelle"]: ligne for ligne in _lignes(response)}


def test_signalements_du_contrat_voyagent_dans_sa_meta_periode(brancher_contexte):
    """Mêmes signalements que `GET /sante` pour ce contrat et ce mois ; vide quand rien."""
    http = brancher_contexte(fin_manquante=("RSC-1",))

    periodes = _par_rsc(http.get("/facturation/meta-periodes"))
    sante = http.get("/sante").json()["signalements"]

    assert len(sante) == 1
    assert sante[0]["mesures"]["dernier_releve_contrat"] == "2026-11-01"
    assert periodes["RSC-1"]["signalements"] == sante
    assert periodes["RSC-2"]["signalements"] == []


def test_signalement_hors_source_hash(brancher_contexte):
    """Un signalement qui apparaît ne change ni l'empreinte ni les verdicts servis."""
    sans = _par_rsc(brancher_contexte().get("/facturation/meta-periodes"))
    response = brancher_contexte(fin_manquante=("RSC-1",)).get("/facturation/meta-periodes")
    avec = _par_rsc(response)

    assert avec["RSC-1"]["signalements"] and not sans["RSC-1"]["signalements"]
    assert response.headers["X-Contract-Version"] == "3"
    for champ in ("source_hash", "qualite", "statut_communication"):
        assert avec["RSC-1"][champ] == sans["RSC-1"][champ]


def test_mois_sans_periode_sur_une_base_non_vide_rend_une_liste_vide(brancher_contexte):
    """Mois demandé hors des données : l'appelant décide, les méta-périodes rendent une liste vide (#832)."""
    response = brancher_contexte().get("/facturation/meta-periodes", params={"mois": "2020-01-01"})

    assert response.status_code == 200
    assert _lignes(response) == []


def test_base_sans_periode_est_un_503_precondition(monkeypatch):
    """Base sans aucune période : `charger()` lève, le handler central rend un 503 explicite (#832)."""
    from electricore.api.services import meta_periodes_service
    from electricore.core.builds import contexte_mensuel

    sans_periode = pl.LazyFrame({"debut": pl.Series([], dtype=pl.Datetime("us", "Europe/Paris"))})
    vide = pl.LazyFrame()
    monkeypatch.setattr(
        contexte_mensuel, "_composer", lambda spine, chronologie, horizon: (vide,) * 4 + (sans_periode,)
    )
    monkeypatch.setattr(
        meta_periodes_service, "contexte_du_mois", lambda mois=None: contexte_mensuel.charger(vide, vide, mois=mois)
    )
    app.dependency_overrides[get_current_api_key] = lambda: "test-key"
    try:
        response = TestClient(app).get("/facturation/meta-periodes")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 503
    assert response.headers["X-Error-Kind"] == "precondition"
    assert "aucune période calculée" in response.json()["detail"]
