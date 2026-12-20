#!/usr/bin/env python3
"""
Réinitialise les curseurs incrémentaux DLT.

DLT stocke l'état dans DEUX endroits :
  1. Fichier local  : ~/.dlt/pipelines/{pipeline}/state.json  (prioritaire au démarrage)
  2. DuckDB         : flux_raw._dlt_pipeline_state            (restauré au lancement)

Ce script met à jour les deux de manière cohérente. La base visée est résolue
par `runtime.duckdb().chemin` (DUCKDB__PATH, .env compris — issue #146) : le script
se lance depuis n'importe quel répertoire.

Usage :
    # Reset complet (efface tous les curseurs → retraite tout depuis le début)
    uv run --extra ingestion python electricore/ingestion/tools/reset_incremental_state.py --clear

    # Reset à une date (retraite les fichiers depuis cette date)
    uv run --extra ingestion python electricore/ingestion/tools/reset_incremental_state.py 2026-03-17
    uv run --extra ingestion python electricore/ingestion/tools/reset_incremental_state.py  # défaut : 2026-03-17
"""

import base64
import json
import sys
import uuid
import zlib
from pathlib import Path

import duckdb

from electricore.config import runtime

DB_PATH = runtime.duckdb().chemin
# Schéma dlt du landing brut (ADR-0020) : `_dlt_pipeline_state` y vit, plus dans le
# legacy `flux_enedis` supprimé. Itère tous les namespaces de l'état → compatible
# avec la fragmentation des curseurs (cf. issue namespace mono/multi-flux).
DATASET = "flux_raw"
RESET_DATE_DEFAULT = "2026-03-17T00:00:00+00:00"

# Préfixe interne DLT dans les valeurs incrémentales (Unicode private use area U+F027)
# Présent dans la version DuckDB du state, absent dans le fichier local JSON
_DLT_VALUE_PREFIX = "\uf027"


def _decode_duckdb_state(state_encoded: str) -> dict:
    """Décode le state DuckDB DLT : base64 → zlib → JSON."""
    raw = base64.b64decode(state_encoded + "==")
    return json.loads(zlib.decompress(raw))


def _encode_duckdb_state(state: dict) -> str:
    """Encode le state DuckDB DLT : JSON → zlib → base64."""
    raw = json.dumps(state, ensure_ascii=False).encode()
    return base64.b64encode(zlib.compress(raw)).decode().rstrip("=")


def _reset_resources(state: dict, reset_to: str | None, value_prefix: str = "") -> list[tuple[str, str]]:
    """
    Modifie en place les curseurs incrémentaux du dict state : ramenés à `reset_to`
    s'ils sont plus récents, ou effacés (last_value → None) si `reset_to` est None.
    Retourne la liste des resources modifiées avec leur ancienne valeur.
    """
    modified = []
    for source_state in state.get("sources", {}).values():
        for res_name, res_state in source_state.get("resources", {}).items():
            for inc in res_state.get("incremental", {}).values():
                old_value = inc.get("last_value")
                old_date = str(old_value or "").lstrip(_DLT_VALUE_PREFIX)
                if reset_to is None and old_value is not None:
                    inc["last_value"] = None
                elif reset_to is not None and old_date > reset_to:
                    inc["last_value"] = value_prefix + reset_to
                else:
                    continue
                inc["unique_hashes"] = []
                modified.append((res_name, old_date))
    return modified


def _load_duckdb_state(con) -> tuple:
    row = con.execute(f"""
        SELECT version, engine_version, pipeline_name, state, _dlt_load_id
        FROM {DATASET}._dlt_pipeline_state
        ORDER BY created_at DESC LIMIT 1
    """).fetchone()
    if not row:
        print("❌ Aucun état dans _dlt_pipeline_state")
        con.close()
        sys.exit(1)
    return row


def _write_duckdb_state(con, version: int, engine_version, pipeline_name: str, state: dict, load_id: str) -> int:
    new_version = version + 1
    con.execute(
        f"""
        INSERT INTO {DATASET}._dlt_pipeline_state
            (version, engine_version, pipeline_name, state, created_at, version_hash, _dlt_load_id, _dlt_id)
        VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, NULL, ?, ?)
    """,
        [new_version, engine_version, pipeline_name, _encode_duckdb_state(state), load_id, str(uuid.uuid4())],
    )
    return new_version


def reset_incremental_state(reset_to: str | None) -> None:
    """Ramène les curseurs incrémentaux (local + DuckDB) à `reset_to`, ou les efface tous si None."""
    if not DB_PATH.exists():
        print(f"❌ Base DuckDB introuvable : {DB_PATH}")
        print("   Exécuter depuis le répertoire electricore/ingestion/")
        sys.exit(1)

    con = duckdb.connect(str(DB_PATH))
    version, engine_version, pipeline_name, state_encoded, load_id = _load_duckdb_state(con)
    icone, cible = ("🗑️ ", "None") if reset_to is None else ("✅", reset_to)

    print(f"📋 Pipeline : {pipeline_name}  |  version DuckDB actuelle : {version}")
    print("🗑️  Mode : effacement complet de tous les curseurs" if reset_to is None else f"📅 Reset vers : {reset_to}")
    print()

    # ── 1. Fichier local (prioritaire pour DLT) ──────────────────────────────
    local_state_path = Path.home() / ".dlt" / "pipelines" / pipeline_name / "state.json"
    modified_local = []
    if local_state_path.exists():
        local_state = json.loads(local_state_path.read_text())
        modified_local = _reset_resources(local_state, reset_to)
        if modified_local:
            for res_name, old_date in modified_local:
                print(f"   {icone} [local] {res_name}: {old_date}  →  {cible}")
            local_state_path.write_text(json.dumps(local_state, indent=2, ensure_ascii=False))
            print(f"   💾 {local_state_path}")
        else:
            print("   ℹ️  Fichier local : aucun curseur à modifier")
    else:
        print(f"   ⚠️  Pas de fichier local : {local_state_path}")

    print()

    # ── 2. DuckDB (autorité après sync) ──────────────────────────────────────
    db_state = _decode_duckdb_state(state_encoded)
    modified_db = _reset_resources(db_state, reset_to, value_prefix=_DLT_VALUE_PREFIX)
    if modified_db:
        for res_name, old_date in modified_db:
            print(f"   {icone} [duckdb] {res_name}: {old_date}  →  {cible}")
        new_version = _write_duckdb_state(con, version, engine_version, pipeline_name, db_state, load_id)
        print(f"   💾 DuckDB version {version} → {new_version}")
    else:
        print("   ℹ️  DuckDB : aucun curseur à modifier")

    con.close()

    total = len(modified_local) + len(modified_db)
    if total:
        print(f"\n✅ {total} curseur(s) " + ("effacé(s)" if reset_to is None else f"réinitialisé(s) au {reset_to}"))
    else:
        print("\nℹ️  Aucune modification nécessaire.")

    print("\n→ Relancer le pipeline :")
    print("   uv run --extra ingestion python -m electricore.ingestion all")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--clear":
        reset_incremental_state(None)
    else:
        reset_to = sys.argv[1] if len(sys.argv) > 1 else RESET_DATE_DEFAULT
        if len(reset_to) == 10:  # YYYY-MM-DD → ISO complet
            reset_to = f"{reset_to}T00:00:00+00:00"
        reset_incremental_state(reset_to)
