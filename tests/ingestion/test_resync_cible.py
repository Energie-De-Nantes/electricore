"""`ingestion <flux> --resync` relit tous les fichiers du flux sans jamais perdre sa table brute.

Incident Enargia du 14/12/2026 : `f15 --resync` passait `refresh="drop_resources"` à dlt.
dlt a supprimé `flux_raw.raw_f15` mais n'a purgé que l'état des resources de la source
(`raw_f15`) ; le curseur de listing vit sous `filesystem_raw_f15` (namespace épinglé,
#346), hors de portée → « F15 : 0 fichiers », table jamais recréée.

Ces tests rejouent le scénario sur un bucket file:// et une base DuckDB jetables :
ingérer N fichiers, resync → la table contient toujours les N fichiers, sans doublon.
"""

import io
import os
import shutil
import time
import zipfile
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("Crypto", reason="Nécessite l'extra [ingestion] : uv sync --extra ingestion")
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad

from electricore.config import runtime
from electricore.ingestion.runner import flux_non_relus, interpreter_flux, lander_brut
from electricore.ingestion.transformers.chaine import StatsChaine

_KEY = bytes.fromhex("00112233445566778899aabbccddeeff")
_IV = bytes.fromhex("ffeeddccbbaa99887766554433221100")
_R64_JSON = (Path(__file__).parents[1] / "fixtures" / "flux" / "r64.json").read_bytes()
_N = 3


def _zip_chiffre(nom_interne: str, contenu: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(nom_interne, contenu)
    return AES.new(_KEY, AES.MODE_CBC, _IV).encrypt(pad(buf.getvalue(), AES.block_size))


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Bucket de N zips R64 chiffrés, trousseau de test, dossier de pipelines dlt jetable."""
    b = tmp_path / "bucket" / "R63_R64_R65_R66_R67_C68"
    b.mkdir(parents=True)
    for i in range(1, _N + 1):
        f = b / f"a_R64_{i}.zip"
        f.write_bytes(_zip_chiffre(f"mesure_{i}.JSON", _R64_JSON))
        ts = time.mktime((2026, 12, i, 12, 0, 0, 0, 0, -1))
        os.utime(f, (ts, ts))
    monkeypatch.setattr(runtime, "FICHIER_ENV", None)
    monkeypatch.setenv("SFTP__URL", f"file://{tmp_path / 'bucket'}/")
    monkeypatch.setenv("AES__TROUSSEAU__test__KEY", _KEY.hex())
    monkeypatch.setenv("AES__TROUSSEAU__test__IV", _IV.hex())
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))  # état local dlt hors de ~/.dlt
    runtime.vider_cache()
    yield tmp_path / "t.duckdb"
    runtime.vider_cache()


def _fichiers(db: Path) -> list[str]:
    con = duckdb.connect(str(db), read_only=True)
    try:
        return [n for (n,) in con.execute("select file_name from flux_raw.raw_r64 order by 1").fetchall()]
    finally:
        con.close()


_ATTENDUS = [f"mesure_{i}.JSON" for i in range(1, _N + 1)]


@pytest.mark.parametrize(
    "flux, drapeau, sans_etat_local",
    [(["r64"], True, False), (["r64"], True, True), (["resync"], False, False)],
    ids=["resync-cible", "resync-cible-etat-local-perdu", "resync-global"],
)
def test_resync_relit_tout_le_flux_sans_doublon(env, flux, drapeau, sans_etat_local):
    lander_brut(env, interpreter_flux(["r64"], None))
    assert _fichiers(env) == _ATTENDUS
    if sans_etat_local:  # l'état ne survit que dans la base (dossier de pipelines effacé)
        shutil.rmtree(env.parent / "dlt")

    stats = lander_brut(env, interpreter_flux(flux, None, resync=drapeau))

    assert stats["R64"].fichiers == _N, "le curseur n'a pas été purgé : aucun fichier relu"
    assert _fichiers(env) == _ATTENDUS


def test_garde_fou_signale_un_resync_qui_ne_relit_rien():
    vide, plein = StatsChaine(), StatsChaine(fichiers=2)
    stats = {"F15": vide, "R64": plein}
    assert flux_non_relus(interpreter_flux(["f15", "r64"], None, resync=True), stats) == ["F15"]
    assert flux_non_relus(interpreter_flux(["resync"], None), stats) == ["F15"]
    assert flux_non_relus(interpreter_flux(["f15", "r64"], None), stats) == []  # incrémental : 0 est normal


def test_passage_limite_ne_fait_pas_avancer_le_curseur(env):
    """Mode `test` (bouton du bot, API) sur la base de prod : le run suivant reprend les fichiers non pris."""
    stats = lander_brut(env, interpreter_flux(["r64"], 1))
    assert stats["R64"].fichiers == 1 and len(_fichiers(env)) == 1

    lander_brut(env, interpreter_flux(["r64"], None))

    assert _fichiers(env) == _ATTENDUS
