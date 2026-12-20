"""Les loaders core sur une base au format de production dbt (#136).

Les tables `flux_enedis.flux_*` sont désormais typées à la source (TIMESTAMPTZ,
BIGINT, DOUBLE — modèles dbt, types XSD). Les loaders ne doivent plus « rattraper »
les types : en particulier, écraser un TIMESTAMPTZ en TIMESTAMP naïf faisait
interpréter l'heure-mur Paris comme de l'UTC par l'aval (`convert_time_zone`),
décalant les instants d'1-2 h. Ce test charge une base construite par le vrai
chemin de production (landing JSON → dbt build) et vérifie le contrat aval :
dtype Pandera ET instant exact.

Skip si dbt n'est pas installé (`uv sync --extra dbt`).
"""

import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import polars as pl
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

RACINE = Path(__file__).parents[3]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"

PARIS = ZoneInfo("Europe/Paris")


@pytest.fixture(scope="module")
def base_prod_dbt(tmp_path_factory):
    """Base DuckDB au format de production : fixtures landées + dbt build."""
    import dlt

    from electricore.ingestion.parsing.xml import xml_vers_dict
    from electricore.ingestion.raw_landing import lander_documents_bruts

    dossier = tmp_path_factory.mktemp("base_dbt")
    db_path = dossier / "flux.duckdb"
    cas = [
        ("c15_avec_releves.xml", "raw_c15"),
        ("r151.xml", "raw_r151"),
        ("r15.xml", "raw_r15"),
        ("r64.json", "raw_r64"),
        ("r67.json", "raw_r67"),
        ("f15.xml", "raw_f15"),
    ]
    for fixture, source in cas:
        contenu = (FIXTURES / fixture).read_bytes()
        document = json.loads(contenu) if fixture.endswith(".json") else xml_vers_dict(contenu)
        # Fixture-LISTE (R67, ADR-0047 : un document par PDL) → une ligne brute par document.
        if isinstance(document, list):
            documents = [
                {"file_name": f"{fixture}_{i}", "modification_date": "2026-01-01T00:00:00", "content": doc}
                for i, doc in enumerate(document)
            ]
        else:
            documents = [{"file_name": fixture, "modification_date": "2026-01-01T00:00:00", "content": document}]
        pipeline = dlt.pipeline(
            pipeline_name=f"test_loaders_{source}",
            destination=dlt.destinations.duckdb(str(db_path)),
            dataset_name="flux_raw",
        )
        lander_documents_bruts(pipeline, source, documents)
    # dbt en sous-processus : ses connexions DuckDB ne survivent pas, les loaders
    # peuvent ensuite ouvrir la base en read_only (configs incompatibles sinon).
    env = {**os.environ, "DBT_DUCKDB_PATH": str(db_path)}
    resultat = subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            "build",
            "--select",
            "+flux_c15",
            "+flux_r151",
            "+flux_r15",
            "+flux_r64",
            "+flux_r67",
            "+flux_f15_detail",
            "+chronologie_releves",
            # Mart SANS `+`, comme le runner : ses ancêtres présents sont tirés par les
            # `+flux_*` ; un `+` bâtirait `stg_r17` sur un `raw_r17` absent (#820).
            "mesures_par_classe",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(dossier / "target"),
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert resultat.returncode == 0, f"dbt build a échoué :\n{resultat.stdout}\n{resultat.stderr}"
    return db_path


def test_c15_charge_des_instants_corrects(base_prod_dbt):
    """L'horodatage C15 reste l'instant vrai de la source (00:01 heure de Paris),
    pas l'heure-mur réinterprétée comme UTC (qui donnait 02:01)."""
    from electricore.core.loaders import c15

    df = c15(database_path=base_prod_dbt).collect()
    assert df.schema["date_evenement"] == pl.Datetime("us", "Europe/Paris")
    (date_evenement,) = df["date_evenement"].to_list()
    # Fixture : <Date_Evenement>2024-10-04T00:01:00+02:00</Date_Evenement>
    assert date_evenement == datetime(2024, 10, 4, 0, 1, tzinfo=PARIS)


def test_c15_porte_unite_et_precision_kwh(base_prod_dbt):
    """Les métadonnées unite/precision="kWh" du C15 (jadis ajoutées en Polars par
    `transform_add_defaults`, désormais littéraux SQL du descripteur, #390) restent
    présentes en sortie du loader — contrat aval inchangé."""
    from electricore.core.loaders import c15

    df = c15(database_path=base_prod_dbt).collect()
    assert df.schema["unite"] == pl.Utf8
    assert df.schema["precision"] == pl.Utf8
    assert df["unite"].unique().to_list() == ["kWh"]
    assert df["precision"].unique().to_list() == ["kWh"]


def test_c15_charge_le_niveau_ouverture_services(base_prod_dbt):
    """Statut de communication (épique #313) : le loader c15() expose le niveau
    d'ouverture aux services (Utf8, xsd:string {0,1,2}) et sa date de bascule (Date),
    de bout en bout (flux_c15 → loader)."""
    from electricore.core.loaders import c15

    df = c15(database_path=base_prod_dbt).collect()
    assert df.schema["niveau_ouverture_services"] == pl.Utf8
    assert df.schema["date_changement_niveau_ouverture_services"] == pl.Date
    # Fixture c15_avec_releves.xml : <Niveau_Ouverture_Services>2</…>, bascule 2018-04-13.
    (niveau,) = df["niveau_ouverture_services"].to_list()
    assert niveau == "2"
    (date_changement,) = df["date_changement_niveau_ouverture_services"].to_list()
    assert date_changement == date(2018, 4, 13)


def test_r15_charge_des_instants_corrects(base_prod_dbt):
    """Même contrat que C15 : l'horodatage R15 est l'instant vrai de la source."""
    from electricore.core.loaders import r15

    df = r15(database_path=base_prod_dbt).collect()
    assert df.schema["date_releve"] == pl.Datetime("us", "Europe/Paris")
    (date_releve,) = df["date_releve"].to_list()
    # Fixture : <Date_Releve>2024-07-30T00:01:00+02:00</Date_Releve>
    assert date_releve == datetime(2024, 7, 30, 0, 1, tzinfo=PARIS)


def test_r151_sert_l_instant_harmonise_et_les_index_entiers(base_prod_dbt):
    """ADR-0042 (#395, révise l'amendement #294 d'ADR-0003) : /flux/r151 sert désormais
    l'INSTANT harmonisé — minuit Paris du jour J+1, le « +1 jour » devenu la conversion
    NATIVE de R151 au boundary flux_r151 (plus la date brute). Index en Int64 (ADR-0034)."""
    from electricore.core.loaders import r151

    df = r151(database_path=base_prod_dbt).collect()
    assert df.schema["date_releve"] == pl.Datetime("us", "Europe/Paris")
    (date_releve,) = df["date_releve"].to_list()
    # Fixture : Date_Releve 2024-04-04 (date nue, fin de journée) → instant minuit Paris J+1.
    assert date_releve == datetime(2024, 4, 5, 0, 0, tzinfo=PARIS)
    assert df.schema["index_hph_kwh"] == pl.Int64


def test_r64_charge_le_flux_brut(base_prod_dbt):
    """Régression #333 : le chemin loader R64 BRUT (`/flux/r64`) se chargeait en Binder
    Error parce que `SCHEMA_R64` déclarait `modification_date` (+ `_source_zip`/`_flux_type`/
    `_json_name`), colonnes que le mart `flux_r64` ne projette pas depuis la refonte
    `releves` (#241/#304/#285). Le mart `releves` n'était pas affecté — d'où une régression
    invisible jusqu'en prod. Ce test exerce le loader brut, pas seulement le mart."""
    from electricore.core.loaders import r64

    df = r64(database_path=base_prod_dbt).collect()
    assert df.height > 0
    assert "modification_date" not in df.columns
    assert {"pdl", "date_releve", "index_base_kwh", "source"} <= set(df.columns)


def test_f15_sert_des_jours_civils(base_prod_dbt):
    """ADR-0042 (#396) : les dates F15 (date_facture/date_debut/date_fin) sont des JOURS
    CIVILS — servies en DATE par /flux/f15_detail, plus en instant Paris (le loader les ancrait
    à tort comme des naïves heure-mur). La source résiduelle est portée par flux_f15_detail."""
    from electricore.core.loaders import f15_detail

    df = f15_detail(database_path=base_prod_dbt).collect()
    assert df.schema["date_facture"] == pl.Date
    assert df.schema["date_debut"] == pl.Date
    assert df.schema["date_fin"] == pl.Date
    assert df["source"].unique().to_list() == ["flux_F15"]


def test_filtre_offset_respecte_la_semantique_europe_paris(base_prod_dbt):
    """ADR-0042 : un filtre de date sur une colonne TIMESTAMPTZ, exécuté à travers la
    connexion du loader (fuseau de session épinglé Paris, #393), respecte la sémantique
    Europe/Paris. L'événement à 00:01 Paris le 2024-10-04 est INCLUS par sa borne de minuit
    Paris (`>= '2024-10-04'`) et EXCLU dès le lendemain (`>= '2024-10-05'`). Le déterminisme
    selon le fuseau de l'hôte (VPS/CI en UTC) est prouvé par test_duckdb_session_timezone ;
    le filtre n'enveloppe plus le littéral par colonne (loader SELECT *, #394-#397)."""
    from electricore.core.loaders import c15

    inclus = c15(database_path=base_prod_dbt).filter({"date_evenement": ">= '2024-10-04'"}).collect()
    assert inclus.height == 1
    exclus = c15(database_path=base_prod_dbt).filter({"date_evenement": ">= '2024-10-05'"}).collect()
    assert exclus.height == 0


@pytest.mark.parametrize("flux", ["c15", "r151", "r15", "r64", "r67"])
def test_aucune_derive_loader_mart(base_prod_dbt, flux):
    """Garde anti-dérive loader↔mart (#333) : chaque colonne déclarée par un `FluxDescriptor`
    doit exister dans le mart correspondant. On exécute le SELECT du loader avec `LIMIT 0` —
    DuckDB lie alors toutes les colonnes référencées sans matérialiser de ligne ; une colonne
    déclarée mais absente du mart lève un Binder Error. Une future dérive (comme #333) échoue
    donc ICI, en test, plutôt qu'en prod sur l'endpoint."""
    from electricore.core.loaders.duckdb.registry import FLUX_DESCRIPTORS
    from electricore.core.loaders.duckdb.sql import build_base_query

    sql = build_base_query(FLUX_DESCRIPTORS[flux])
    con = duckdb.connect(str(base_prod_dbt), read_only=True)
    try:
        con.execute(f"SELECT * FROM ({sql}) LIMIT 0")  # Binder Error si dérive
    except duckdb.BinderException as exc:  # pragma: no cover - chemin d'échec explicite
        pytest.fail(f"Dérive loader↔mart sur {flux} : {str(exc).splitlines()[0]}")
    finally:
        con.close()


def test_flux_c15_sert_les_plages_hc_par_saison(base_prod_dbt, monkeypatch):
    """#756 : plages HC saison haute / basse servies par `GET /flux/c15` et son export Arrow.
    La fixture réelle est antérieure au C15 v5.1.1 : sa plage unique vaut pour les deux saisons."""
    import zipfile
    from io import BytesIO

    from fastapi.testclient import TestClient

    from electricore.api.main import app
    from electricore.api.security import get_current_api_key

    monkeypatch.setenv("DUCKDB__PATH", str(base_prod_dbt))
    monkeypatch.setitem(app.dependency_overrides, get_current_api_key, lambda: "test-key")
    client = TestClient(app)
    attendu = {
        "id_plage_hc_saison_haute": "603",
        "libelle_plage_hc_saison_haute": "HC (21H02-5H02)",
        "id_plage_hc_saison_basse": "603",
        "libelle_plage_hc_saison_basse": "HC (21H02-5H02)",
    }

    reponse = client.get("/flux/c15")
    export = client.get("/flux/c15.arrow")
    export_xlsx = client.get("/flux/c15.xlsx")

    assert (reponse.status_code, export.status_code, export_xlsx.status_code) == (200, 200, 200)
    (ligne,) = reponse.json()["data"]
    assert {c: ligne[c] for c in attendu} == attendu
    (ligne_arrow,) = pl.read_ipc_stream(BytesIO(export.content)).select(list(attendu)).to_dicts()
    assert ligne_arrow == attendu
    with zipfile.ZipFile(BytesIO(export_xlsx.content)) as zf:
        chaines_xlsx = zf.read("xl/sharedStrings.xml").decode()
    assert all(f">{c}<" in chaines_xlsx for c in attendu)


def test_etat_enedis_du_xml_a_la_reponse_sans_donnee_personnelle(base_prod_dbt, monkeypatch):
    """#783 : chemin réel complet (XML → dbt → loaders → service → HTTP). La fixture C15 porte
    nom, téléphone et adresse : rien n'en sort, sauf le code postal de l'installation."""
    from electricore_client.models import EtatEnedis
    from fastapi.testclient import TestClient

    from electricore.api.main import app
    from electricore.api.security import get_current_api_key

    monkeypatch.setenv("DUCKDB__PATH", str(base_prod_dbt))
    monkeypatch.setitem(app.dependency_overrides, get_current_api_key, lambda: "test-key")
    client = TestClient(app)

    cite = client.post("/perimetre/etat-enedis", json={"rsc": ["248912973"]})
    non_cite = client.post("/perimetre/etat-enedis", json={"rsc": []})

    assert (cite.status_code, non_cite.status_code) == (200, 200), cite.text
    (contrat,) = EtatEnedis.model_validate(cite.json()).contrats
    assert (contrat.connue, contrat.puissance_souscrite_kva, contrat.formule_tarifaire_fournisseur) == (
        True,
        6.0,
        "base",
    )
    assert contrat.statut_communication == "communicante"
    (point,) = EtatEnedis.model_validate(non_cite.json()).points_sans_contrat
    assert (point.ref_situation_contractuelle, point.code_postal) == ("248912973", "00000")
    mois = cite.json()["mois"]
    assert (mois["dernier_releve_r151"], mois["nb_communicants"]) == ("2024-04-05", 0)
    for personnel in ("ANONYME", "Anonyme", "0600000000", "EXEMPLE", "LIGNE ADRESSE"):
        assert personnel not in cite.text + non_cite.text


def test_derniers_releves_contrats_ignore_les_bornes_sans_releve(base_prod_dbt):
    """Dernier relevé par contrat = max des lignes de la chronologie qui ont une source."""
    from electricore.core.loaders import chronologie_releves, derniers_releves_contrats

    chronologie = chronologie_releves(base_prod_dbt).collect()
    attendu = dict(
        chronologie.filter(pl.col("source").is_not_null())
        .group_by("ref_situation_contractuelle")
        .agg(pl.col("date_releve").max())
        .iter_rows()
    )
    assert attendu
    derniers = dict(derniers_releves_contrats(base_prod_dbt).collect().iter_rows())
    assert derniers == attendu
    # Jour civil de Paris : `_jour()` d'une borne du 1er à minuit ne doit pas glisser à la veille.
    assert {str(d.tzinfo) for d in derniers.values()} == {"Europe/Paris"}


def test_mesures_sans_cadran_lit_le_mart_sur_la_forme_de_la_verification(base_prod_dbt):
    """#814 : le loader lit le vrai mart `mesures_par_classe`, et la vérification s'y applique."""
    from electricore.core.loaders import mesures_sans_cadran
    from electricore.core.sante import Lectures
    from electricore.core.sante.verifications import classe_sans_cadran

    mesures = mesures_sans_cadran(base_prod_dbt).collect()
    assert {"flux", "pdl", "cote", "id_calendrier", "classe_temporelle", "cadran", "valeur"} <= set(mesures.columns)
    assert mesures["cadran"].null_count() == mesures.height
    # r151.xml : seule une classe fournisseur reste sans cadran (côté exclu, liste ouverte) ;
    # toutes ses classes distributeur ont un cadran, donc rien à signaler.
    assert mesures.select("flux", "cote").unique().rows() == [("R151", "fournisseur")]
    assert classe_sans_cadran(Lectures(mesures_sans_cadran=mesures)) == []


def test_sante_du_xml_a_la_reponse(base_prod_dbt, monkeypatch):
    """#786 : chemin réel complet (XML → dbt → loaders → vérifications → HTTP). La fixture n'a
    aucune entrée de contrat, donc aucune période : sans mois ou sur un mois nommé, la santé
    refuse de répondre « rien à signaler ». Les flux ne dépendent pas du mois : la vraie vue
    d'audit des séquences répond, `mois` nul."""
    from electricore_client.models import Sante
    from fastapi.testclient import TestClient

    from electricore.api.main import app
    from electricore.api.security import get_current_api_key

    monkeypatch.setenv("DUCKDB__PATH", str(base_prod_dbt))
    monkeypatch.setitem(app.dependency_overrides, get_current_api_key, lambda: "test-key")
    client = TestClient(app)

    sans_mois = client.get("/sante")
    assert (sans_mois.status_code, sans_mois.headers["X-Error-Kind"]) == (503, "precondition"), sans_mois.text

    mois_nomme = client.get("/sante", params={"mois": "2024-10-01"})
    assert (mois_nomme.status_code, mois_nomme.headers["X-Error-Kind"]) == (503, "precondition"), mois_nomme.text

    flux = client.get("/sante", params={"sujet": "flux"})
    assert flux.status_code == 200, flux.text
    assert Sante.model_validate(flux.json()).mois is None
