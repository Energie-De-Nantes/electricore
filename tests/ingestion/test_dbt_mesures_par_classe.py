"""Couche longue R151 et mart `mesures_par_classe` (ADR-0061, #813).

Harnais in-process : lande une fixture R151 schéma-valide (XSD R151 v1.2.0) qui porte
la forme relevée par le spike #811 — un calendrier distributeur `DN999999` dont la seule
classe est `INCONNU` —, lance `dbt build --select +mesures_par_classe` et lit le mart.

Situations de la fixture `r151_classe_inconnue.xml` :
- PRM …813 : DI000003 (4 cadrans) côté distributeur, HPSEM / HCWE côté fournisseur ;
- PRM …814 : DN999999 / INCONNU côté distributeur (valeur sans cadran) ;
- PRM …815 : aucun index distributeur (relevé aux index tous vides), INCONNU côté
  fournisseur.

Skip si dbt absent (`uv sync --extra dbt`).
"""

from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

from electricore.ingestion.parsing.xml import xml_vers_dict  # noqa: E402

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"

TEST_WARN = "assert_mesures_par_classe_sans_cadran_distributeur"


@pytest.fixture
def mart(tmp_path, monkeypatch):
    """Lande la fixture DEUX fois (re-livraison du même fichier sous un autre nom), bâtit
    `+mesures_par_classe` en stockant les échecs des tests, rend (lignes du mart, résultats dbt)."""
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    db_path = tmp_path / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_mesures_par_classe",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    contenu = xml_vers_dict((FIXTURES / "r151_classe_inconnue.xml").read_bytes())
    lander_documents_bruts(
        pipeline,
        "raw_r151",
        [
            {"file_name": nom, "modification_date": "2026-12-02T00:00:00", "content": contenu}
            for nom in ("r151_a.xml", "r151_b.xml")
        ],
    )
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(db_path))

    resultat = dbtRunner().invoke(
        [
            "build",
            "--select",
            # Sans raw_r64, raw_r15, raw_c15, raw_r67 ni raw_r17 (flux optionnels, #815-#820) : on
            # sélectionne le mart SANS `+`, comme le runner, ses ancêtres R151 étant tirés à
            # part. Le mart se construit avec le seul R151.
            "+int_r151__index_par_classe",
            "mesures_par_classe",
            "--store-failures",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(tmp_path / "target"),
        ]
    )
    assert resultat.success, f"dbt build mesures_par_classe a échoué : {resultat.exception}"
    statuts = {r.node.name: (str(r.status), r.failures) for r in resultat.result.results}

    con = duckdb.connect(str(db_path))
    cur = con.execute("select * from flux_enedis.mesures_par_classe")
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    warn = con.execute(f"select * from flux_enedis_dbt_test__audit.{TEST_WARN} where flux = 'R151'").fetchall()
    con.close()
    return lignes, statuts, warn


def _ligne(lignes, pdl, cote, classe):
    trouvees = [x for x in lignes if x["pdl"] == pdl and x["cote"] == cote and x["classe_temporelle"] == classe]
    assert len(trouvees) == 1, f"{pdl}/{cote}/{classe} : {len(trouvees)} lignes"
    return trouvees[0]


def test_classe_inconnue_garde_sa_valeur_sans_cadran(mart):
    lignes, _, _ = mart
    inconnu = _ligne(lignes, "99000000000814", "distributeur", "INCONNU")

    assert inconnu["id_calendrier"] == "DN999999"
    assert inconnu["cadran"] is None
    assert inconnu["valeur"] == 8452  # 8 452 117 Wh → kWh entiers (ADR-0034)
    assert inconnu["grandeur"] == "index"
    assert inconnu["unite"] == "kWh"
    assert inconnu["flux"] == "R151"


def test_toutes_les_classes_des_deux_cotes_avec_leur_cadran(mart):
    lignes, _, _ = mart
    obtenu = {
        (x["pdl"], x["cote"], x["id_calendrier"], x["classe_temporelle"], x["cadran"], x["valeur"]) for x in lignes
    }

    assert obtenu == {
        ("99000000000813", "distributeur", "DI000003", "HCB", "hcb", 15670),
        ("99000000000813", "distributeur", "DI000003", "HPB", "hpb", 12823),
        ("99000000000813", "distributeur", "DI000003", "HCH", "hch", 6107),
        ("99000000000813", "distributeur", "DI000003", "HPH", "hph", 5933),
        ("99000000000813", "fournisseur", "FC020831", "HPSEM", None, 20118),
        ("99000000000813", "fournisseur", "FC020831", "HCWE", None, 20417),
        ("99000000000814", "distributeur", "DN999999", "INCONNU", None, 8452),
        ("99000000000814", "fournisseur", "FC000012", "BASE", "base", 8452),
        ("99000000000815", "fournisseur", "FC022034", "INCONNU", None, 3021),
    }


def test_cle_unique_malgre_la_relivraison(mart):
    """La re-livraison du même relevé (deux fichiers) ne duplique pas la ligne : la clé
    (identité de relevé ADR-0028 + côté + calendrier + classe) est unique, test dbt compris."""
    lignes, statuts, _ = mart
    cles = [(x["mesure_id"], x["cote"], x["id_calendrier"], x["classe_temporelle"]) for x in lignes]

    assert len(cles) == len(set(cles)) == 9
    assert statuts["assert_mesures_par_classe_cle_unique"][0] == "pass"


def test_warn_compte_les_classes_sans_cadran_cote_distributeur(mart):
    """Le test `warn` remonte une seule ligne : (R151, DN999999, INCONNU), 1 valeur.
    Ni le côté fournisseur (HPSEM, HCWE, INCONNU), ni le relevé aux index distributeur
    tous vides (PRM …815) ne sont comptés."""
    _, statuts, warn = mart

    assert statuts[TEST_WARN] == ("warn", 1)
    assert warn == [("R151", "DN999999", "INCONNU", 1, 1)]


def test_sans_raw_optionnels_le_mart_ne_porte_que_le_r151(mart):
    """R64, R15, C15, R67 et R17 optionnels (#815-#820) : une base sans leurs tables brutes bâtit
    quand même le mart, avec le R151 ; les bornes `debut`/`fin` des énergies R67 existent,
    vides."""
    lignes, _, _ = mart
    assert lignes and {x["flux"] for x in lignes} == {"R151"}
    assert {(x["debut"], x["fin"]) for x in lignes} == {(None, None)}
