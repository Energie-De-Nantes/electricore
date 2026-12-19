"""Plages heures creuses saison haute / saison basse du C15 (`flux_c15`, #756).

Depuis le guide C15 v5.1.1 (TURPE 7), `Structure_Tarifaire/Plages_Heures_Creuses` porte
une plage par saison, repérée par `Periode` (SAISON_HAUTE / SAISON_BASSE) et non par sa
position. Avant, une plage unique non saisonnalisée (`Id_Plage_Heures_Creuses` à plat)
valait toute l'année : elle remplit les deux saisons. Skip si dbt absent.
"""

from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

PROJET_DBT = Path(__file__).parents[2] / "electricore" / "ingestion" / "dbt"

COLONNES = (
    "id_plage_hc_saison_haute",
    "libelle_plage_hc_saison_haute",
    "id_plage_hc_saison_basse",
    "libelle_plage_hc_saison_basse",
)


def _prm(rsc: str, structure: dict) -> dict:
    return {
        "Id_PRM": f"PDL-{rsc}",
        "Situation_Contractuelle": [
            {
                "Ref_Situation_Contractuelle": rsc,
                "Structure_Tarifaire": [{"Puissance_Souscrite": "6", **structure}],
            }
        ],
        "Evenement_Declencheur": [{"Nature_Evenement": "MES", "Date_Evenement": "2025-11-10T00:01:00+01:00"}],
    }


def _plage(id_plage: str, libelle: str, periode: str) -> dict:
    return {"Id_Plage_Heures_Creuses": id_plage, "Libelle_Plage_Heures_Creuses": libelle, "Periode": periode}


@pytest.fixture(scope="module")
def lignes(tmp_path_factory) -> dict[str, dict]:
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    prms = [
        # Saison basse listée d'abord : l'appariement se fait sur Periode, pas sur l'ordre.
        _prm(
            "saisonnalise",
            {
                "Plages_Heures_Creuses": [
                    {
                        "Plage_Heures_Creuses": [
                            _plage("2", "HC (1H00-7H00;11H00-13H00)", "SAISON_BASSE"),
                            _plage("1", "HC (1H00-6H00;12H30-15H30)", "SAISON_HAUTE"),
                        ]
                    }
                ]
            },
        ),
        _prm("non-saisonnalise", {"Id_Plage_Heures_Creuses": "603", "Libelle_Plage_Heures_Creuses": "HC (21H02-5H02)"}),
        _prm("sans-plage", {}),
    ]
    tmp = tmp_path_factory.mktemp("c15_plages_hc")
    db_path = tmp / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_c15_plages_hc",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    document = {"file_name": "c15.xml", "modification_date": "2025-11-11T00:00:00", "content": {"PRM": prms}}
    lander_documents_bruts(pipeline, "raw_c15", [document])
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_DUCKDB_PATH", str(db_path))
        # build (modèles + seed de correspondance des classes, ADR-0061), sans les data tests.
        commande = ["build", "--select", "+flux_c15", "--resource-type", "model", "--resource-type", "seed"]
        commande += ["--target-path", str(tmp / "target")]
        res = dbtRunner().invoke([*commande, "--project-dir", str(PROJET_DBT), "--profiles-dir", str(PROJET_DBT)])
    assert res.success, res.exception
    con = duckdb.connect(str(db_path))
    try:
        df = con.execute("select * from flux_enedis.flux_c15").pl()
    finally:
        con.close()
    return {ligne["ref_situation_contractuelle"]: ligne for ligne in df.to_dicts()}


@pytest.mark.parametrize(
    ("rsc", "attendu"),
    [
        ("saisonnalise", ("1", "HC (1H00-6H00;12H30-15H30)", "2", "HC (1H00-7H00;11H00-13H00)")),
        ("non-saisonnalise", ("603", "HC (21H02-5H02)", "603", "HC (21H02-5H02)")),
        ("sans-plage", (None, None, None, None)),
    ],
)
def test_plage_hc_par_saison(lignes, rsc, attendu):
    assert tuple(lignes[rsc][c] for c in COLONNES) == attendu
