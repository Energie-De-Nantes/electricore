"""8ᵉ cadran pointe dans les modèles larges (ADR-0061, #819).

Harnais golden dbt in-process (modèle : `test_dbt_r67_golden.py`). Pointe rejoint la liste
des cadrans injectée dans dbt (`cadrans_releve`) : la colonne existe partout où la liste se
déplie, alimentée quand le flux porte la classe de pointe, vide en C5.

- R67 C4 : grille distributeur sans code calendrier, classes HPH/HCH/HPE/HCE/Pointe (forme
  relevée par le spike #811, constats §1). Le document est dérivé de l'en-tête de la fixture
  R67 réelle ; PRM fictif en 99…. La classe `Pointe` alimente `energie_pointe_kwh`.
- C5 (fixtures R67 et R151 existantes) : la colonne pointe est vide.

Skip si dbt absent (`uv sync --extra dbt`).
"""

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

PDL_C4 = "99000000000819"


def _quantite(wh: int) -> dict:
    return {
        "dateCreation": "2026-02-03 05:05:21",
        "dbtMesure": "2026-01-01",
        "finMesure": "2026-02-01",
        "codeNature": "R",
        "libelleNature": "Réel",
        "codeStatut": "I",
        "libelleStatut": "Initial",
        "quantite": wh,
    }


def _document_r67_c4(en_tete: dict) -> dict:
    """Un mois d'hiver d'un C4 avec pointe : grille D sans `codeCalendrier` (spike #811)."""
    classes = {"Pointe": 12000, "HPH": 30000, "HCH": 18000, "HPE": 0, "HCE": 0}
    return {
        "header": en_tete,
        "mesures": [
            {
                "idPrm": PDL_C4,
                "periode": {"dateDebut": "2025-06-01 00:00:00", "dateFin": "2026-06-01 00:00:00"},
                "contexte": [
                    {
                        "etapeMetier": "FACT",
                        "idMotifReleve": "CYCL",
                        "libelleMotifReleve": "Relève cyclique",
                        "grandeur": [
                            {
                                "grandeurMetier": "CONS",
                                "grandeurPhysique": "EA",
                                "unite": "Wh",
                                "calendrier": [
                                    {
                                        "codeGrille": "D",
                                        "libelleGrille": "Distributeur",
                                        "classeTemporelle": [
                                            {"idClasseTemporelle": classe, "quantite": [_quantite(wh)]}
                                            for classe, wh in classes.items()
                                        ],
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ],
    }


def _construire(tmp_path, monkeypatch, raw: str, documents: list[dict], modele: str) -> list[dict]:
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    db_path = tmp_path / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name=f"test_pointe_{raw}",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    lander_documents_bruts(
        pipeline,
        raw,
        [
            {"file_name": f"{raw}_{i}", "modification_date": "2026-02-04T00:00:00", "content": doc}
            for i, doc in enumerate(documents)
        ],
    )
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(db_path))
    resultat = dbtRunner().invoke(
        [
            "build",
            "--select",
            f"+{modele}",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(tmp_path / "target"),
        ]
    )
    assert resultat.success, f"dbt build +{modele} a échoué : {resultat.exception}"
    con = duckdb.connect(str(db_path))
    cur = con.execute(f"select * from flux_enedis.{modele}")
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes


def test_r67_c4_la_classe_pointe_alimente_energie_pointe(tmp_path, monkeypatch):
    documents = json.loads((FIXTURES / "r67.json").read_text())
    lignes = _construire(
        tmp_path, monkeypatch, "raw_r67", [*documents, _document_r67_c4(documents[0]["header"])], "flux_r67"
    )

    (c4,) = [x for x in lignes if x["pdl"] == PDL_C4]
    assert c4["energie_pointe_kwh"] == 12  # 12 000 Wh → kWh (ADR-0034)
    assert (c4["energie_hph_kwh"], c4["energie_hch_kwh"]) == (30, 18)
    # La pointe ne se fond pas dans les heures pleines (pas de synthèse hp ← pointe).
    assert c4["energie_hp_kwh"] is None
    # C5 : aucune pointe.
    assert all(x["energie_pointe_kwh"] is None for x in lignes if x["pdl"] != PDL_C4)


def test_r151_c5_index_pointe_vide(tmp_path, monkeypatch):
    contenu = xml_vers_dict((FIXTURES / "r151.xml").read_bytes())
    lignes = _construire(tmp_path, monkeypatch, "raw_r151", [contenu], "flux_r151")

    assert lignes
    assert all(x["index_pointe_kwh"] is None for x in lignes)
