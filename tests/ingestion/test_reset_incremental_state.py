"""Le tool de reset des curseurs DLT honore DUCKDB__PATH (issue #146).

`ingestion/tools/` n'est pas un package : on exécute le module par chemin, comme le
ferait `uv run python tools/reset_incremental_state.py`.
"""

import importlib.util
from pathlib import Path

_CHEMIN_TOOL = Path(__file__).parents[2] / "electricore" / "ingestion" / "tools" / "reset_incremental_state.py"


def _charger_tool():
    spec = importlib.util.spec_from_file_location("reset_incremental_state", _CHEMIN_TOOL)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_le_tool_honore_duckdb_path(monkeypatch):
    """DUCKDB__PATH posé → le tool vise cette base, plus un chemin relatif au CWD."""
    monkeypatch.setenv("DUCKDB__PATH", "/data/autre.duckdb")
    tool = _charger_tool()
    assert tool.DB_PATH == Path("/data/autre.duckdb")


def _etat(*valeurs):
    return {
        "sources": {
            "s": {
                "resources": {
                    f"r{i}": {"incremental": {"c": {"last_value": v, "unique_hashes": ["h"]}}}
                    for i, v in enumerate(valeurs)
                }
            }
        }
    }


def _valeurs(etat):
    return [r["incremental"]["c"]["last_value"] for r in etat["sources"]["s"]["resources"].values()]


def test_reset_ramene_seulement_les_curseurs_plus_recents():
    tool = _charger_tool()
    etat = _etat("\uf0272026-05-01T00:00:00+00:00", "\uf0272026-01-01T00:00:00+00:00", None)
    modifies = tool._reset_resources(etat, "2026-03-17T00:00:00+00:00", value_prefix="\uf027")
    assert modifies == [("r0", "2026-05-01T00:00:00+00:00")]
    assert _valeurs(etat) == ["\uf0272026-03-17T00:00:00+00:00", "\uf0272026-01-01T00:00:00+00:00", None]
    assert etat["sources"]["s"]["resources"]["r1"]["incremental"]["c"]["unique_hashes"] == ["h"]


def test_reset_none_efface_tous_les_curseurs_poses():
    tool = _charger_tool()
    etat = _etat("2026-05-01", None)
    assert tool._reset_resources(etat, None) == [("r0", "2026-05-01")]
    assert _valeurs(etat) == [None, None]
