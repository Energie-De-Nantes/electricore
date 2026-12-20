"""Couche longue R67 et énergie C4 complète (ADR-0061, #818).

Harnais in-process : lande une fixture R67 C4 de la forme relevée par le spike #811
(grille distributeur `D` SANS code calendrier, classes HPH / HCH / HPE / HCE / Pointe,
plus une grille fournisseur BASE) et la fixture R151 du mart (#813), puis lance la vraie
sélection du runner (`construire_dbt`) et lit `flux_r67` et `mesures_par_classe`.

La fixture C4 est livrée DEUX fois (re-livraison, `modification_date` plus récente pour
le second fichier) : le mart ne garde que la plus récente, comme `flux_r67`.

Skip si dbt absent (`uv sync --extra dbt`).
"""

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from electricore.ingestion.parsing.xml import xml_vers_dict  # noqa: E402

RACINE = Path(__file__).parents[2]
FIXTURES = RACINE / "tests" / "fixtures" / "flux"
PDL_C4 = "99000000000818"
JANVIER, JUILLET = date(2025, 1, 1), date(2025, 7, 1)


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts
    from electricore.ingestion.runner import construire_dbt

    db_path = tmp_path_factory.mktemp("r67_c4") / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_r67_mesures_par_classe",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    (doc_c4,) = json.loads((FIXTURES / "r67_c4.json").read_text())
    lander_documents_bruts(
        pipeline,
        "raw_r67",
        [
            {"file_name": "r67_c4_a.json", "modification_date": "2025-08-10T00:00:00", "content": doc_c4},
            {"file_name": "r67_c4_b.json", "modification_date": "2025-09-10T00:00:00", "content": doc_c4},
        ],
    )
    lander_documents_bruts(
        pipeline,
        "raw_r151",
        [
            {
                "file_name": "r151.xml",
                "modification_date": "2026-12-02T00:00:00",
                "content": xml_vers_dict((FIXTURES / "r151_classe_inconnue.xml").read_bytes()),
            }
        ],
    )
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_DUCKDB_PATH", str(db_path))
        assert construire_dbt(db_path), "le runner doit bâtir flux_r67 et mesures_par_classe"
    return db_path


def _lire(db_path: Path, requete: str) -> list[dict]:
    con = duckdb.connect(str(db_path))
    cur = con.execute(requete)
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes


def test_mart_garde_toutes_les_classes_c4_des_deux_grilles(base):
    lignes = _lire(base, f"select * from flux_enedis.mesures_par_classe where flux = 'R67' and pdl = '{PDL_C4}'")
    obtenu = {(x["cote"], x["id_calendrier"], x["classe_temporelle"], x["debut"], x["valeur"]) for x in lignes}

    assert obtenu == {
        ("distributeur", None, "HPH", JANVIER, 4213),
        ("distributeur", None, "HCH", JANVIER, 2587),
        ("distributeur", None, "HPE", JANVIER, 0),
        ("distributeur", None, "HCE", JANVIER, 0),
        ("distributeur", None, "Pointe", JANVIER, 912),
        ("distributeur", None, "HPH", JUILLET, 0),
        ("distributeur", None, "HCH", JUILLET, 0),
        ("distributeur", None, "HPE", JUILLET, 3104),
        ("distributeur", None, "HCE", JUILLET, 1896),
        ("distributeur", None, "Pointe", JUILLET, 0),
        ("fournisseur", "FC000010", "BASE", JANVIER, 7712),
        ("fournisseur", "FC000010", "BASE", JUILLET, 5000),
    }
    assert {x["grandeur"] for x in lignes} == {"energie"}
    assert {x["unite"] for x in lignes} == {"kWh"}
    assert {x["fin"] for x in lignes if x["debut"] == JUILLET} == {date(2025, 8, 1)}


def test_ete_c4_tombe_sur_les_cadrans_saison_basse(base):
    lignes = _lire(base, f"select * from flux_enedis.mesures_par_classe where flux = 'R67' and pdl = '{PDL_C4}'")
    cadrans = {x["classe_temporelle"]: x["cadran"] for x in lignes}

    assert cadrans == {"HPH": "hph", "HCH": "hch", "HPE": "hpb", "HCE": "hcb", "BASE": "base", "Pointe": "pointe"}


def test_flux_r67_c4_complet_ete_compris(base):
    """Le large garde la priorité de grille de l'ADR-0047 (D avant F) et reçoit l'énergie
    d'été en hpb/hcb : plus de période C4 vide d'avril à septembre."""
    lignes = _lire(base, f"select * from flux_enedis.flux_r67 where pdl = '{PDL_C4}' order by debut")
    energies = [
        (x["debut"], x["energie_hph_kwh"], x["energie_hch_kwh"], x["energie_hpb_kwh"], x["energie_hcb_kwh"])
        for x in lignes
    ]

    assert energies == [(JANVIER, 4213, 2587, 0, 0), (JUILLET, 0, 0, 3104, 1896)]
    # Pointe (#819) : la classe `Pointe` de la grille D alimente energie_pointe_kwh.
    assert [x["energie_pointe_kwh"] for x in lignes] == [912, 0]
    assert {(x["code_grille"], x["code_calendrier"]) for x in lignes} == {("D", None)}
    assert all(x["energie_base_kwh"] is None for x in lignes)


def test_relivraison_r67_garde_la_plus_recente_et_la_cle_reste_unique(base):
    lignes = _lire(base, "select * from flux_enedis.mesures_par_classe")
    r67 = [x for x in lignes if x["flux"] == "R67"]
    cles = [(x["flux"], x["mesure_id"], x["cote"], x["id_calendrier"], x["classe_temporelle"]) for x in lignes]

    assert {x["occurrence_id"].split("#")[0] for x in r67} == {"r67_c4_b.json"}
    assert len(cles) == len(set(cles)) == 9 + 12  # R151 (#813) + R67 C4
