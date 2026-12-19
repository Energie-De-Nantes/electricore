"""R17 dans le mart `mesures_par_classe` (ADR-0061, #820).

Harnais in-process : lande une fixture R151 (le mart en a besoin) et la fixture R17 C4
`r17_c4.xml` (forgée, schéma-valide XSD 0132 v1.9.1) DEUX fois — re-livraison du même
fichier sous un autre nom —, lance `dbt build` du mart et lit les
lignes R17 du mart.

Situations de la fixture `r17_c4.xml` (segment C4, grille distributeur) :
- PRM …820 : relevé d'avril en RECTIFICATIF puis ANNULE dans le même Corps_PRM (HPE,
  HCE) — ordre discriminant : sans la règle de statut, l'ANNULE (dernière occurrence)
  gagnerait ;
- PRM …821 : relevé de mai INITIAL, programmation 5 classes (Pointe, HPH, HCH, HPE, HCE)
  en énergie active (EA), plus une énergie réactive (ER) en HPE.

Skip si dbt absent (`uv sync --extra dbt`).
"""

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

from electricore.ingestion.parsing.xml import xml_vers_dict  # noqa: E402

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"


def _documents(fixture: str, noms: tuple[str, ...]) -> list[dict]:
    contenu = xml_vers_dict((FIXTURES / fixture).read_bytes())
    return [{"file_name": nom, "modification_date": "2026-06-02T00:00:00", "content": contenu} for nom in noms]


@pytest.fixture
def mart(tmp_path, monkeypatch):
    """Bâtit le mart `mesures_par_classe` sur R151 + R17 (ce dernier livré deux fois), rend
    (lignes R17 du mart, statuts des nœuds dbt)."""
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    db_path = tmp_path / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_mesures_par_classe_r17",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    lander_documents_bruts(pipeline, "raw_r151", _documents("r151_classe_inconnue.xml", ("r151_a.xml",)))
    lander_documents_bruts(pipeline, "raw_r17", _documents("r17_c4.xml", ("r17_a.xml", "r17_b.xml")))
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(db_path))

    resultat = dbtRunner().invoke(
        [
            "build",
            "--select",
            # Mart SANS `+`, comme le runner : un `+` bâtirait les stagings des flux
            # optionnels absents (R64, R15, C15, R67).
            "+int_r151__index_par_classe",
            "+int_r17__index_par_classe",
            "mesures_par_classe",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(tmp_path / "target"),
        ]
    )
    assert resultat.success, f"dbt build mesures_par_classe a échoué : {resultat.exception}"
    statuts = {r.node.name: str(r.status) for r in resultat.result.results}

    con = duckdb.connect(str(db_path))
    cur = con.execute("select * from flux_enedis.mesures_par_classe where flux = 'R17'")
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes, statuts


def test_classes_r17_mappees_par_le_seed(mart):
    """HPE/HCE (« été », vocabulaire C2-C4) tombent sur hpb/hcb, HPH/HCH sur hph/hch ;
    l'index est l'index nouveau, en kWh entiers (floor, ADR-0034)."""
    lignes, _ = mart
    obtenu = {
        (x["pdl"], x["classe_temporelle"], x["cadran"], x["valeur"])
        for x in lignes
        if x["classe_temporelle"] != "Pointe"
    }

    assert obtenu == {
        ("99000000000820", "HPE", "hpb", 6500),
        ("99000000000820", "HCE", "hcb", 3800),
        ("99000000000821", "HPH", "hph", 41000),
        ("99000000000821", "HCH", "hch", 23000),
        ("99000000000821", "HPE", "hpb", 18420),
        ("99000000000821", "HCE", "hcb", 11230),
    }


def test_toutes_les_classes_gardees_pointe_comprise(mart):
    """La classe Pointe reste dans le mart avec sa valeur et tombe sur le cadran pointe (#819)."""
    lignes, _ = mart
    (pointe,) = [x for x in lignes if x["classe_temporelle"] == "Pointe"]

    assert pointe["pdl"] == "99000000000821"
    assert pointe["valeur"] == 1200
    assert pointe["cadran"] == "pointe"


def test_convention_des_lignes_longues(mart):
    """Grille distributeur, grandeur index (énergie active seule : l'ER en kVArh n'entre
    pas), unité kWh, date de fin de la période de mesure."""
    lignes, _ = mart

    assert {x["cote"] for x in lignes} == {"distributeur"}
    assert {x["grandeur"] for x in lignes} == {"index"}
    assert {x["unite"] for x in lignes} == {"kWh"}
    assert {x["id_calendrier"] for x in lignes} == {None}  # le R17 ne porte pas de code calendrier
    paris = ZoneInfo("Europe/Paris")
    dates = {x["pdl"]: x["date_releve"] for x in lignes}  # instants : égalité indépendante du fuseau de session
    assert dates == {
        "99000000000820": datetime(2026, 4, 30, tzinfo=paris),
        "99000000000821": datetime(2026, 5, 31, tzinfo=paris),
    }


def test_rectificatif_remplace_l_annule_et_cle_unique(mart):
    """Le relevé ANNULE est écarté, le RECTIFICATIF fait foi ; la re-livraison du fichier
    ne duplique rien : la clé (mesure, côté, calendrier, classe) est unique."""
    lignes, statuts = mart
    cles = [(x["mesure_id"], x["cote"], x["id_calendrier"], x["classe_temporelle"]) for x in lignes]

    assert len(cles) == len(set(cles)) == 7
    # L'ANNULE (7000/4000) suit le RECTIFICATIF dans la fixture : il gagnerait sans la règle de statut.
    valeurs = {x["classe_temporelle"]: x["valeur"] for x in lignes if x["pdl"] == "99000000000820"}
    assert valeurs == {"HPE": 6500, "HCE": 3800}
    assert statuts["assert_mesures_par_classe_cle_unique"] == "pass"
