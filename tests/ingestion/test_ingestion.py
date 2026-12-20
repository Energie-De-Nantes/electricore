"""Contrat CLI du runner de production dbt (#134).

L'API (`/ingestion/run`) subprocess le runner avec un mode : chaque valeur de `ModeIngestion`
doit être interprétable par `ingestion`, avec la même sémantique que l'ex-runner
legacy (test = échantillon, all = tout, sélection de flux, reset = re-téléchargement
complet via drop_sources).
"""

import pytest

from electricore.api.services.ingestion_service import ModeIngestion
from electricore.ingestion.runner import PlanRun, flux_aveugles, interpreter_flux
from electricore.ingestion.transformers.chaine import StatsChaine


def test_flux_aveugles_ne_retient_que_les_flux_sans_document():
    """Escalade per-flux généralisée à la chaîne (ADR-0037 ext.) : seuls les flux à 0
    document produit + ≥ 1 échec (quel qu'en soit l'étage) remontent."""
    stats = {
        "R64": StatsChaine(documents=0, echecs_dechiffrement=3),  # aveugle → clé manquante
        "C15": StatsChaine(documents=10, echecs_extraction=1),  # échec isolé toléré
        "R151": StatsChaine(documents=5),  # tout va bien
        "F15": StatsChaine(documents=0),  # aucun document, aucun échec (vide par nature)
    }
    assert flux_aveugles(stats) == ["R64"]


def test_resume_chaine_rend_visibles_documents_et_echecs_par_etage():
    """Observabilité (ADR-0037 ext.) : le bilan par flux remonte le compteur de documents
    (entrée du prédicat) et les échecs par étage — capturés dans job.output pour le bot."""
    from electricore.ingestion.runner import _resume_chaine

    ligne = _resume_chaine(
        "R64",
        StatsChaine(fichiers=3, dechiffres=3, extraits=2, documents=1, echecs_extraction=1, echecs_linearisation=1),
    )
    assert "R64" in ligne
    assert "1 document" in ligne
    assert "extraction=1" in ligne and "linéarisation=1" in ligne


def test_resume_chaine_flux_propre_ne_montre_pas_de_section_echecs():
    """Un flux sans échec n'affiche aucune section d'échecs (bruit minimal)."""
    from electricore.ingestion.runner import _resume_chaine

    ligne = _resume_chaine("R151", StatsChaine(fichiers=5, dechiffres=5, extraits=5, documents=5))
    assert "échec" not in ligne.lower()


def test_les_modes_de_l_api_sont_interpretables():
    plans = {mode.value: interpreter_flux([mode.value], max_files=None) for mode in ModeIngestion}
    assert plans["all"] == PlanRun(selection=None, max_files=None, refresh=None, rebuild=False)
    assert plans["test"] == PlanRun(selection=None, max_files=2, refresh=None, rebuild=False)
    # r151 n'est plus un mode d'enum mais un flux (FLUX_CONNUS, #510) ; sa sélection est
    # couverte par test_selection_multi_flux.
    # rebuild = re-matérialiser depuis le brut, zéro réseau (~13 s) — le geste
    # standard après un changement de modèle (#140).
    assert plans["rebuild"] == PlanRun(selection=None, max_files=None, refresh=None, rebuild=True)
    # resync = repartir de zéro : état incrémental dlt purgé, tout re-téléchargé
    # (exceptionnel : brut perdu/corrompu).
    assert plans["resync"] == PlanRun(selection=None, max_files=None, refresh="drop_sources", rebuild=False)


def test_selection_multi_flux():
    plan = interpreter_flux(["r151", "c15"], max_files=None)
    assert plan.selection == ["R151", "C15"]


def test_selection_accepte_c12_et_affaires():
    """c12 et affaires sont des flux connus (flux.yaml) : ingérables comme les autres (#535)."""
    plan = interpreter_flux(["c12", "affaires"], max_files=None)
    assert plan.selection == ["C12", "AFFAIRES"]


def test_selection_accepte_r17():
    """R17 (index et consommations C2-C4) est un flux connu : `python -m
    electricore.ingestion r17` le sélectionne (#647)."""
    plan = interpreter_flux(["r17"], max_files=None)
    assert plan.selection == ["R17"]


def test_flux_inconnu_leve_une_erreur_explicite():
    """Un typo dans la liste de flux doit échouer fort — pas sélectionner silencieusement
    rien (#535 : le runner valide via le même helper `flux_connus()` que l'API)."""
    import pytest

    with pytest.raises(ValueError, match="bogus"):
        interpreter_flux(["bogus"], max_files=None)


def test_resync_cible_purge_l_etat_du_seul_flux_selectionne():
    """`--resync` sur une liste de flux → `drop_resources` scopé au run (purge le seul
    curseur des flux sélectionnés, pour rejouer un curseur bloqué). Cas d'usage : R67
    ponctuel dont le curseur a avancé au listing sans atterrissage."""
    plan = interpreter_flux(["r67"], max_files=None, resync=True)
    assert plan.selection == ["R67"]
    assert plan.refresh == "drop_resources"


def test_sans_resync_une_liste_de_flux_ne_purge_rien():
    """Le défaut reste l'incrémental : pas de drapeau → aucun refresh."""
    assert interpreter_flux(["r67"], max_files=None).refresh is None


def test_resync_cible_ne_se_confond_pas_avec_le_mode_resync_global():
    """Deux purges distinctes : le MODE `resync` rejoue TOUS les flux (`drop_sources`) ;
    le DRAPEAU `--resync` sur une liste rejoue les SEULS flux visés (`drop_resources`)."""
    assert interpreter_flux(["resync"], max_files=None).refresh == "drop_sources"
    assert interpreter_flux(["r67"], max_files=None, resync=True).refresh == "drop_resources"


def test_la_base_par_defaut_honore_duckdb_path(monkeypatch):
    """En conteneur, DUCKDB__PATH pointe le volume de données (docker-compose) :
    le runner doit l'honorer, comme l'API et les loaders."""
    from electricore.ingestion.runner import chemin_db_defaut

    monkeypatch.setenv("DUCKDB__PATH", "/data/flux_enedis_pipeline.duckdb")
    assert str(chemin_db_defaut()) == "/data/flux_enedis_pipeline.duckdb"
    monkeypatch.delenv("DUCKDB__PATH")
    assert chemin_db_defaut().name == "flux_enedis_pipeline.duckdb"


def test_la_base_par_defaut_honore_le_dotenv(tmp_path, monkeypatch):
    """Même résolution que l'API et les loaders core (issue #146) : un DUCKDB__PATH
    porté par le .env vaut pour le runner aussi, pas seulement pour l'API."""
    from pathlib import Path

    from electricore.config import runtime
    from electricore.ingestion.runner import chemin_db_defaut

    monkeypatch.delenv("DUCKDB__PATH", raising=False)
    fichier_env = tmp_path / ".env"
    fichier_env.write_text("DUCKDB__PATH=/data/depuis_dotenv.duckdb\n")
    monkeypatch.setattr(runtime, "FICHIER_ENV", fichier_env)
    runtime.vider_cache()

    assert chemin_db_defaut() == Path("/data/depuis_dotenv.duckdb")


def test_l_api_subprocess_le_runner_dbt():
    """La bascule #134 : /ingestion/run lance le chemin dbt, plus le parseur legacy."""
    from electricore.api.services.ingestion_service import _build_pipeline_command

    commande = _build_pipeline_command("all")
    assert "electricore.ingestion" in commande
    assert "electricore.ingestion.pipeline_production" not in commande


BARRES_DLT = "--- Normalize flux_enedis_brut ---\nFiles: 1/2 (50.0%) | Time: 0.03s\n" * 30
# Message réel de l'incident edn (04/10), avec le préfixe du runner : ~480 caractères.
OOM_DBT = (
    "🔨 dbt build\n  ✗ flux_r151 [error] — Runtime Error in model flux_r151 (models/flux/flux_r151.sql) "
    "Out of Memory Error: could not allocate block of size 256.0 KiB (6.2 GiB/6.2 GiB used) "
    "Possible solutions: * Reducing the number of threads (SET threads=X) * Disabling insertion-order "
    "preservation (SET preserve_insertion_order=false) * Increasing the memory limit (SET memory_limit='...GB') "
    "See also https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads\n❌ dbt build a échoué\n"
)


@pytest.mark.parametrize(
    ("stdout", "stderr", "returncode", "cause"),
    [
        # #298 : diagnostic dbt sur stdout, stderr vide.
        ("Failure in test not_null_flux_affaires_statut\n❌ dbt build a échoué\n", "", 1, "not_null_flux_affaires"),
        # Incident edn 04/10 : stderr plein de barres dlt, le nœud dbt en échec est sur stdout.
        (OOM_DBT, BARRES_DLT, 1, "✗ flux_r151 [error]"),
        # Un traceback rattrapé dans stderr ne détourne pas d'un échec prévu sur stdout.
        (OOM_DBT, "Traceback (most recent call last):\nKeyError: x\n" + BARRES_DLT, 1, "✗ flux_r151 [error]"),
        # Exception non rattrapée : le traceback termine stderr, après les barres.
        (
            "🚀 Landing brut\n",
            BARRES_DLT + "Traceback (most recent call last):\nValueError: boom\n",
            1,
            "ValueError: boom",
        ),
        # Kill par signal (OOM-killer du conteneur) : ni « ❌ » ni traceback.
        ("🔨 dbt build\n", BARRES_DLT, -9, "signal 9"),
    ],
    ids=["stdout_seul", "barres_dlt_et_echec_dbt", "traceback_rattrape", "traceback", "signal"],
)
def test_job_en_echec_expose_la_vraie_cause(monkeypatch, stdout, stderr, returncode, cause):
    """Un job en échec expose la vraie cause dans `error`, jamais les barres de progression
    dlt ni un « exit code 1 » nu (#298), et capture stdout dans `output`."""
    import subprocess
    from datetime import datetime

    from electricore.api.services import ingestion_service
    from electricore.api.services.ingestion_service import JobIngestion, StatutIngestion, _run_pipeline

    monkeypatch.setattr(
        ingestion_service.subprocess,
        "run",
        lambda *a, **k: subprocess.CompletedProcess(args=a, returncode=returncode, stdout=stdout, stderr=stderr),
    )

    job = JobIngestion(id="j1", mode="test", status=StatutIngestion.running, started_at=datetime.now())
    _run_pipeline(job)

    assert job.status == StatutIngestion.failed
    assert cause in (job.error or "")
    assert job.output == stdout.strip()


def test_main_echoue_si_un_flux_est_aveugle(monkeypatch):
    """Escalade per-flux bout-en-bout (ADR-0037, #353) : un flux à 0 déchiffrement réussi
    fait sortir `main` en code ≠ 0 → l'API marque le job `failed` → la surveillance bot
    alerte (chaîne existante, aucun nouveau code bot)."""
    import sys

    import pytest

    from electricore.ingestion import runner
    from electricore.ingestion.transformers.chaine import StatsChaine

    monkeypatch.setattr(runner.runtime, "valider", lambda *a, **k: None)
    monkeypatch.setattr(
        runner, "lander_brut", lambda db, plan: {"R64": StatsChaine(documents=0, echecs_dechiffrement=3)}
    )
    monkeypatch.setattr(runner, "construire_dbt", lambda db: True)  # les flux sains ont buildé
    monkeypatch.setattr(runner, "bilan", lambda db: None)
    monkeypatch.setattr(sys, "argv", ["prog", "all", "--db", "/tmp/peu_importe.duckdb"])

    with pytest.raises(SystemExit) as exc:
        runner.main()
    assert exc.value.code == 1


def test_executions_en_echec_rend_les_jobs_en_echec_sous_la_forme_core(monkeypatch):
    """#833 : la santé lit les échecs par cette fonction publique, plus par le registre privé."""
    import asyncio
    import subprocess

    from electricore.api.services import ingestion_service
    from electricore.core.sante import ExecutionEnEchec

    monkeypatch.setattr(
        ingestion_service.subprocess,
        "run",
        # Le mode `all` échoue, le mode `test` réussit.
        lambda cmd, **k: subprocess.CompletedProcess(
            args=cmd, returncode=int("all" in cmd), stdout="❌ boom" if "all" in cmd else "", stderr=""
        ),
    )

    async def _lancer():
        return await ingestion_service.start_job("all"), await ingestion_service.start_job("test")

    echec, succes = asyncio.run(_lancer())  # `asyncio.run` attend la fin de l'exécuteur : jobs terminés

    ids = {echec.id, succes.id}
    executions = [e for e in ingestion_service.executions_en_echec() if e.id in ids]
    assert executions == [ExecutionEnEchec(id=echec.id, mode="all", date=echec.started_at, erreur="❌ boom")]
