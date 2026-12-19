"""Couche longue R64 et mart `mesures_par_classe` (ADR-0061, #815).

Harnais in-process : lande des R64 JSON (schéma R64 v1.2.1), lance `dbt build` et lit le
mart long et le large `flux_r64`. La fixture C1-C4 `r64_c1c4_classes.json` suit la forme
relevée par le spike #811 : calendrier distributeur `D` (sans code), points SANS `iv`,
types RM / RC, classes P / HPH / HCH / HPE / HCE et HP / HC / P.

Situations :
- PRM …816 (RM) : P, HPH, HCH, HPE, HCE → HPE/HCE tombent sur hpb/hcb, P sur pointe (#819) ;
- PRM …817 (RC) : HP, HC, P, puis RE-LIVRÉ plus tard avec la seule classe P (spike §2) ;
- `r64.json` (Linky C5, iv=0) : DI000003 côté distributeur, FC… côté fournisseur.

R151 landé aussi : le mart réunit les couches longues R151 et R64 (sources requises).
Skip si dbt absent (`uv sync --extra dbt`).
"""

import copy
import json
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
C4_SAISONS, C4_RELIVRE = "99000000000816", "99000000000817"


def _relivraison_pointe_seule(document: dict) -> dict:
    """Re-livraison du relevé …817 où ne reste que la classe P (sans cadran)."""
    doc = copy.deepcopy(document)
    doc["mesures"] = [m for m in doc["mesures"] if m["idPrm"] == C4_RELIVRE]
    for ctx in doc["mesures"][0]["contexte"]:
        for g in ctx["grandeur"]:
            for cal in g["calendrier"]:
                cal["classeTemporelle"] = [c for c in cal["classeTemporelle"] if c["idClasseTemporelle"] == "P"]
    return doc


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    tmp_path = tmp_path_factory.mktemp("r64_long")
    db_path = tmp_path / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_mesures_par_classe_r64",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    c1c4 = json.loads((FIXTURES / "r64_c1c4_classes.json").read_text())
    lander_documents_bruts(
        pipeline,
        "raw_r64",
        [
            {"file_name": "r64_c1c4.json", "modification_date": "2026-12-01T00:00:00", "content": c1c4},
            {
                "file_name": "r64_c1c4_relivraison.json",
                "modification_date": "2026-12-02T00:00:00",
                "content": _relivraison_pointe_seule(c1c4),
            },
            {
                "file_name": "r64.json",
                "modification_date": "2026-12-01T00:00:00",
                "content": json.loads((FIXTURES / "r64.json").read_text()),
            },
        ],
    )
    lander_documents_bruts(
        pipeline,
        "raw_r151",
        [
            {
                "file_name": "r151.xml",
                "modification_date": "2026-12-01T00:00:00",
                "content": xml_vers_dict((FIXTURES / "r151_classe_inconnue.xml").read_bytes()),
            }
        ],
    )

    mp = pytest.MonkeyPatch()
    mp.setenv("DBT_DUCKDB_PATH", str(db_path))
    resultat = dbtRunner().invoke(
        [
            "build",
            "--select",
            # Sans raw_r15 (optionnel) : le mart SANS `+`, comme le runner, ancêtres tirés à part.
            "+int_r64__index_par_classe",
            "+int_r151__index_par_classe",
            "mesures_par_classe",
            "+flux_r64",
            "--store-failures",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(tmp_path / "target"),
        ]
    )
    mp.undo()
    assert resultat.success, f"dbt build a échoué : {resultat.exception}"
    statuts = {r.node.name: (str(r.status), r.failures) for r in resultat.result.results}

    con = duckdb.connect(str(db_path))

    def lire(sql):
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

    lu = {
        "mart": lire("select * from flux_enedis.mesures_par_classe where flux = 'R64'"),
        "large": {x["pdl"]: x for x in lire("select * from flux_enedis.flux_r64")},
        "warn": con.execute(f"select * from flux_enedis_dbt_test__audit.{TEST_WARN} where flux = 'R64'").fetchall(),
        "statuts": statuts,
    }
    con.close()
    return lu


def _classes(mart, pdl):
    return {
        (x["cote"], x["id_calendrier"], x["classe_temporelle"], x["cadran"], x["valeur"])
        for x in mart
        if x["pdl"] == pdl
    }


def test_c1c4_toutes_les_classes_dans_le_mart(base):
    """HPE/HCE → hpb/hcb ; P → pointe (8ᵉ cadran, #819)."""
    assert _classes(base["mart"], C4_SAISONS) == {
        ("distributeur", "D", "P", "pointe", 3120),
        ("distributeur", "D", "HPH", "hph", 41250),
        ("distributeur", "D", "HCH", "hch", 18760),
        ("distributeur", "D", "HPE", "hpb", 52310),
        ("distributeur", "D", "HCE", "hcb", 23004),
    }
    ligne = next(x for x in base["mart"] if x["pdl"] == C4_SAISONS)
    assert (ligne["grandeur"], ligne["unite"]) == ("index", "kWh")
    assert ligne["mesure_id"] == base["large"][C4_SAISONS]["releve_id"]


def test_c1c4_le_large_recoit_hpe_hce_en_saison_basse(base):
    large = base["large"][C4_SAISONS]

    assert large["id_calendrier_distributeur"] == "D"
    assert (large["index_hph_kwh"], large["index_hch_kwh"]) == (41250, 18760)
    assert (large["index_hpb_kwh"], large["index_hcb_kwh"]) == (52310, 23004)
    assert large["index_base_kwh"] is None and large["index_hp_kwh"] is None


def test_c1c4_la_classe_p_alimente_index_pointe(base):
    """#819 : la classe P du calendrier `D` (C1-C4) remplit `index_pointe_kwh`, sans se
    fondre dans les heures pleines ; les C5 Linky l'ont vide."""
    assert base["large"][C4_SAISONS]["index_pointe_kwh"] == 3120
    assert base["large"]["99331145115979"]["index_pointe_kwh"] is None


def test_relivraison_aux_seules_classes_sans_cadran_gagne_entiere(base):
    """Spike §2 : la livraison la plus récente gagne ENTIÈRE, quelles que soient ses
    classes (dédoublonner puis pivoter). Ici elle n'a que P : le relevé large ne porte que
    la pointe ; les HP/HC de l'ancienne livraison ne sont pas mélangés à la nouvelle."""
    assert _classes(base["mart"], C4_RELIVRE) == {("distributeur", "D", "P", "pointe", 1520)}

    large = base["large"][C4_RELIVRE]
    assert large["occurrence_id"] == "r64_c1c4_relivraison.json#1"
    assert large["index_pointe_kwh"] == 1520
    assert all(large[f"index_{c}_kwh"] is None for c in ("base", "hp", "hc", "hph", "hch", "hpb", "hcb"))


def test_linky_les_deux_cotes(base):
    assert _classes(base["mart"], "99331145115979") == {
        ("distributeur", "DI000003", "HPB", "hpb", 15923),
        ("distributeur", "DI000003", "HPH", "hph", 10497),
        ("distributeur", "DI000003", "HCH", "hch", 7742),
        ("distributeur", "DI000003", "HCB", "hcb", 13514),
        ("fournisseur", "FC022035", "HP", "hp", 26419),
        ("fournisseur", "FC022035", "HC", "hc", 21258),
    }


def test_cle_unique_et_plus_de_warn_sur_la_pointe(base):
    assert base["statuts"]["assert_mesures_par_classe_cle_unique"][0] == "pass"
    # P a son cadran (#819) : plus aucune valeur distributeur sans cadran côté R64.
    assert base["warn"] == []
