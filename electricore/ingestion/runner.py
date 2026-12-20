"""Ingestion des flux Enedis : SFTP → landing brut JSON → modèles dbt (ADR-0020).

Chemin complet du prototype dbt sur données réelles :
1. DLT déplace (SFTP, déchiffrement AES, unzip) et dépose chaque document intégral
   en colonne JSON dans `flux_raw.raw_<flux>` (source `flux_enedis_brut`) ;
2. `dbt build` matérialise les tables `main.flux_*` (staging + linéarisation + data
   tests not_null).

Usage :
    uv run python -m electricore.ingestion test            # 2 fichiers/flux
    uv run python -m electricore.ingestion all             # tout
    uv run python -m electricore.ingestion r151 c15        # sélection
    uv run python -m electricore.ingestion all --db /tmp/flux_dbt.duckdb

Chemin de production (#134) : la base par défaut est la base de prod
(`flux_enedis_pipeline.duckdb`), les modèles se matérialisent dans le schéma
`flux_enedis` (mêmes tables que l'ex-legacy → l'aval ne voit rien), le brut vit
dans `flux_raw`. `--db` permet une base jetable pour les validations.
"""

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import dlt
import yaml

from electricore.config import runtime
from electricore.ingestion.config import flux_connus
from electricore.ingestion.sources.sftp_enedis import ESPACE_ETAT_INCREMENTAL
from electricore.ingestion.sources.sftp_enedis_brut import flux_enedis_brut
from electricore.ingestion.transformers.chaine import StatsChaine

# DLT écrit sur stderr — on laisse faire, on ne lit que stdout
logging.disable(logging.CRITICAL)

ICI = Path(__file__).parent
PROJET_DBT = ICI / "dbt"


def chemin_db_defaut() -> Path:
    """Base cible par défaut : DUCKDB__PATH (.env compris, volume Docker via compose)
    sinon la base de prod locale — résolution partagée avec l'API et les loaders
    core via le registre runtime (`runtime.duckdb().chemin`, #141/#146)."""
    return runtime.duckdb().chemin


@contextmanager
def pont_dbt_duckdb(db_path: str | Path):
    """Seul pont os.environ → dbt (ADR-0025) : pose DBT_DUCKDB_PATH le temps de
    l'invocation in-process, restaure l'état antérieur ensuite (try/finally) pour
    ne pas survivre dans un éventuel process API. `env_var()` est l'unique
    mécanisme de paramétrage de `profiles.yml` côté dbt."""
    ancienne = os.environ.get("DBT_DUCKDB_PATH")
    os.environ["DBT_DUCKDB_PATH"] = str(db_path)
    try:
        yield
    finally:
        if ancienne is None:
            os.environ.pop("DBT_DUCKDB_PATH", None)
        else:
            os.environ["DBT_DUCKDB_PATH"] = ancienne


def _out(msg: str) -> None:
    print(msg, flush=True)


@dataclass(frozen=True)
class PlanRun:
    """Interprétation des arguments de flux du CLI (contrat partagé avec l'API)."""

    selection: list[str] | None  # None = tous les flux
    max_files: int | None
    refresh: str | None  # "drop_sources" = resync (état incrémental purgé, tout re-téléchargé)
    rebuild: bool = False  # True = saute le landing, dbt build seul (zéro réseau)


def interpreter_flux(flux: list[str], max_files: int | None, resync: bool = False) -> PlanRun:
    """Traduit les arguments de flux (modes API compris) en plan d'exécution.

    - 'all'     → tous les flux ;
    - 'test'    → tous les flux, 2 fichiers chacun (smoke) ;
    - 'rebuild' → re-matérialise les tables depuis le brut, zéro réseau (~13 s) —
                  le geste standard après un changement de modèle dbt (#140) ;
    - 'resync'  → état incrémental dlt purgé sur TOUS les flux, tout re-téléchargé
                  (`drop_sources`, exceptionnel : brut perdu/corrompu) ;
    - sinon     → liste de flux (r151 c15 …), upper-casée vers les clés de flux.yaml.

    `resync=True` (drapeau `--resync`) ne vaut que pour la branche liste-de-flux : il
    purge l'état incrémental des SEULS flux sélectionnés pour rejouer un curseur bloqué sans
    re-télécharger les autres flux. Le marqueur `drop_resources` n'est PAS passé tel quel à
    dlt : `lander_brut` purge lui-même le curseur et garde la table (merge `file_name`). Sans effet sur
    'all'/'test'/'rebuild'/'resync' (ces modes ont déjà leur propre refresh).
    """
    if flux == ["all"]:
        return PlanRun(selection=None, max_files=max_files, refresh=None)
    if flux == ["test"]:
        return PlanRun(selection=None, max_files=max_files or 2, refresh=None)
    if flux == ["rebuild"]:
        return PlanRun(selection=None, max_files=max_files, refresh=None, rebuild=True)
    if flux == ["resync"]:
        return PlanRun(selection=None, max_files=max_files, refresh="drop_sources")
    inconnus = [f for f in flux if f.lower() not in flux_connus()]
    if inconnus:
        raise ValueError(f"Flux inconnu(s) : {', '.join(inconnus)}. Flux connus : {', '.join(sorted(flux_connus()))}.")
    refresh = "drop_resources" if resync else None
    return PlanRun(selection=[f.upper() for f in flux], max_files=max_files, refresh=refresh)


# Un lecteur de la base (requête API) empêche dlt de l'ouvrir en écriture, et dlt ne réessaie pas.
_VERROU_RELANCES = 3
_VERROU_ATTENTE_S = 30.0


def _reessayer_si_verrou[T](etape: Callable[[], T]) -> T:
    """Rejoue `etape` tant qu'un autre process verrouille la base ; toute autre erreur remonte.

    Par étape et dans le process, pas en relançant le job : si le verrou tombe au chargement,
    dlt reprend ses paquets en attente sans ré-extraire, et seules les stats de la première
    extraction portent encore l'alerte « flux aveugle ». Côté dbt : `retries` de profiles.yml.
    """
    for restantes in range(_VERROU_RELANCES, 0, -1):
        try:
            return etape()
        except Exception as exc:  # dlt emballe l'IOException DuckDB dans ses propres types
            if "could not set lock" not in str(exc).lower():
                raise
            _out(f"⏳ Base verrouillée par un lecteur, nouvel essai dans {_VERROU_ATTENTE_S:.0f} s ({restantes} max)")
            time.sleep(_VERROU_ATTENTE_S)
    return etape()


def lander_brut(db_path: Path, plan: PlanRun) -> dict[str, StatsChaine]:
    """Étape 1 : SFTP → tables raw_<flux> (colonne JSON) dans flux_raw.

    Retourne les stats de chaîne agrégées par flux (escalade per-flux, ADR-0037 étendu) :
    le caller décide ensuite si un flux aveugle doit faire échouer le job.
    """
    config = yaml.safe_load((ICI / "config" / "flux.yaml").read_text())
    if plan.selection:
        config = {k: v for k, v in config.items() if k in plan.selection}

    stats: dict[str, StatsChaine] = {}
    pipeline = dlt.pipeline(
        pipeline_name=f"flux_brut_{db_path.stem}",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
        progress="log",
    )
    refresh = plan.refresh
    if refresh == "drop_resources":
        # `--resync` ciblé : dlt `drop_resources` supprime la table `raw_<flux>` mais ne purge
        # que l'état des resources de la source (`raw_<flux>`), pas le curseur de listing
        # `filesystem_raw_<flux>` → 0 fichier relu, table perdue (F15, 14/12/2026). On purge
        # donc nous-mêmes ce curseur, sans toucher à la table : tout est relu, le merge sur
        # `file_name` dédoublonne. `sync_destination` d'abord : l'état local peut être absent
        # ou plus ancien que celui rangé dans la base.
        _reessayer_si_verrou(pipeline.sync_destination)
        with pipeline.managed_state() as etat:
            curseurs = etat.get("sources", {}).get(ESPACE_ETAT_INCREMENTAL, {}).get("resources", {})
            for flux in config:
                curseurs.pop(f"filesystem_raw_{flux.lower()}", None)
        refresh = None
    info = _reessayer_si_verrou(
        lambda: pipeline.run(flux_enedis_brut(config, max_files=plan.max_files, stats=stats), refresh=refresh)
    )
    for paquet in info.load_packages:
        for job in paquet.jobs.get("completed_jobs", []):
            _out(f"  landé : {job.job_file_info.table_name}")
    # Bilan de chaîne par flux (ADR-0037 étendu) : rend le mouvement et les échecs par étage
    # visibles dans job.output (escalade lisible par l'humain et le bot, sans nouveau canal).
    for flux, s in stats.items():
        _out(_resume_chaine(flux, s))
    return stats


def _resume_chaine(flux: str, s: StatsChaine) -> str:
    """Bilan d'une chaîne de flux, une ligne (ADR-0037 étendu).

    Surface d'observabilité : remonte le mouvement étage par étage et, s'il y a des échecs,
    leur ventilation. Imprimé sur stdout → capturé dans `job.output` par le seam subprocess
    de l'API → visible au détail de job du bot, sans nouveau canal d'alerte.
    """
    ligne = (
        f"  {flux} : {s.fichiers} fichiers → {s.dechiffres} déchiffrés → "
        f"{s.extraits} extraits → {s.documents} documents"
    )
    if s.echecs():
        ligne += (
            f" — échecs : déchiffrement={s.echecs_dechiffrement}, "
            f"extraction={s.echecs_extraction}, linéarisation={s.echecs_linearisation}"
        )
    return ligne


def flux_aveugles(stats: dict[str, StatsChaine]) -> list[str]:
    """Flux aveugles : des fichiers, mais 0 document produit malgré ≥ 1 échec → étage sombre.

    Cœur de l'escalade per-flux généralisée à la chaîne (ADR-0037 étendu) : un flux est
    aveugle quel que soit l'étage qui l'a rendu muet (clé AES manquante au déchiffrement,
    zips tous corrompus à l'extraction, documents tous malformés à la linéarisation). Enedis
    fait évoluer chaque flux indépendamment, donc on capte exactement le flux qui bascule
    seul, sans seuil global. Un échec isolé (d'autres documents passent) n'y figure pas — il
    est toléré.
    """
    return [flux for flux, s in stats.items() if s.flux_aveugle()]


def flux_non_relus(plan: PlanRun, stats: dict[str, StatsChaine]) -> list[str]:
    """Garde-fou resync : flux dont le resync n'a relu AUCUN fichier.

    Un resync purge le curseur pour tout relire ; 0 fichier veut dire curseur non purgé (le
    bug du 14/12/2026) ou SFTP vide — dans les deux cas un humain doit regarder la table brute.
    """
    return [flux for flux, s in stats.items() if plan.refresh and s.fichiers == 0]


def _msg_flux_aveugles(aveugles: list[str]) -> str:
    """Message d'erreur unique des flux aveugles (réutilisé aux chemins échec dbt + succès)."""
    return (
        f"❌ Flux aveugles (0 document produit) : {', '.join(aveugles)} "
        "— étage(s) sombre(s) au bilan de chaîne ci-dessus"
    )


# Modèles dbt servis par chaque table brute (raw_r15 sert deux linéarisations).
MODELES_PAR_RAW = {
    "raw_c15": ["flux_c15"],
    "raw_c12": ["flux_c12"],
    "raw_r17": ["flux_r17"],
    "raw_r15": ["flux_r15", "flux_r15_acc"],
    "raw_r151": ["flux_r151"],
    "raw_f12": ["flux_f12_detail"],
    "raw_f15": ["flux_f15_detail"],
    "raw_r64": ["flux_r64"],
    # R67 (mesures facturantes, ADR-0047) : asset PARALLÈLE, jamais ajouté aux gardes
    # des marts périodiques (`releves`/`chronologie_releves`) ci-dessous — son énergie
    # est déjà différenciée par période, hors de l'union des relevés index.
    "raw_r67": ["flux_r67"],
    "raw_affaires": ["flux_affaires"],
}


def construire_dbt(db_path: Path) -> bool:
    """Étape 2 : dbt build (modèles + data tests), restreint aux tables brutes landées.

    La restriction --select évite l'échec sur les sources absentes (sélection
    partielle de flux, smoke avec max_files tombant sur des zips sans contenu utile
    comme les R64 de l'ère CSV).
    """
    import duckdb
    from dbt.cli.main import dbtRunner

    con = duckdb.connect(str(db_path), read_only=True)
    presentes = {t for (t,) in con.execute("select table_name from information_schema.tables").fetchall()}
    con.close()
    selection = [f"+{modele}" for raw, modeles in MODELES_PAR_RAW.items() if raw in presentes for modele in modeles]
    # Marts périodiques (`releves`, `chronologie_releves`) : mêmes trois sources C15 + R151/R64.
    periodiques_ok = {"raw_c15", "raw_r151", "raw_r64"} <= presentes
    # Le modèle de relevés canonique `releves` (mart, ADR-0029) est un DESCENDANT des
    # flux : les `+flux_*` (ancêtres) ne l'atteignent pas. On l'ajoute dès que ses trois
    # sources sont matérialisables (C15 + périodiques R151/R64) — sinon un arm d'union
    # pointerait un flux non construit. On sélectionne `+releves` (et non `releves` nu) :
    # le graph operator tire TOUS ses ancêtres, dont l'adapter intermédiaire
    # `int_releves__c15` qui n'est pas un `flux_*` (sinon : Catalog Error « int_releves__c15
    # does not exist », cf. régression test_runner_construit_releves). Les flux ancêtres,
    # déjà dans `selection` via `+flux_*`, sont dédoublonnés par dbt.
    if periodiques_ok:
        selection.append("+releves")
    # La spine de la Chronologie du contrat (mart, ADR-0041) est un DESCENDANT de flux_c15 :
    # même raison que `releves`, les `+flux_*` ne l'atteignent pas. Elle ne dépend que de C15
    # (événements + grille FACTURATION calendaire) → on l'ajoute dès que raw_c15 est landé.
    if "raw_c15" in presentes:
        selection.append("+spine_contrat")
    # La Chronologie des relevés (mart, ADR-0041) projette la spine sur l'énergie : elle
    # apparie les relevés (canoniques) aux bornes de la spine. Mêmes sources que `releves`
    # (C15 + R151/R64) ; `+chronologie_releves` tire ses ancêtres (spine, releves, flux_*).
    if periodiques_ok:
        selection.append("+chronologie_releves")
    # Les mesures par classe temporelle (mart, ADR-0061) réunissent les couches longues par
    # flux : descendant des couches longues, pas d'un `flux_*` → ajouté dès que raw_r151
    # est landé. SANS `+` : ses ancêtres présents (couches longues, seed) sont déjà tirés
    # par les `+flux_*`, et un `+` bâtirait `stg_r64`/`stg_r15`/`stg_c15`/`stg_r67` sur une
    # table brute absente (R64, R15, C15, R67 et R17 optionnels, unionés par le mart
    # seulement s'ils existent, #815/#816/#817/#818/#820).
    if "raw_r151" in presentes:
        selection.append("mesures_par_classe")
    # L'audit de séquences (mart, #645/PRD #644) union TOUTES les tables brutes portant
    # un numéro de séquence nommé (R64/R67 ponctuels exclus, hors champ des règles) : même
    # motif que les marts périodiques — on ne le construit que si toutes ses sources sont
    # matérialisables, sinon dbt échoue sur une source absente (smoke/dev partiel).
    # `raw_r17` n'en fait PAS partie : table optionnelle (pas de PRM C2-C4 → jamais de
    # R17), unionée par le mart seulement si elle existe (#647).
    audit_sequences_ok = {
        "raw_c15",
        "raw_r15",
        "raw_f12",
        "raw_f15",
        "raw_r151",
        "raw_c12",
        "raw_affaires",
    } <= presentes
    if audit_sequences_ok:
        selection.append("+audit_sequences")
    if not selection:
        _out("  aucune table brute landée — rien à construire")
        return False

    with pont_dbt_duckdb(db_path):
        resultat = dbtRunner().invoke(
            [
                "build",
                "--select",
                *selection,
                "--project-dir",
                str(PROJET_DBT),
                "--profiles-dir",
                str(PROJET_DBT),
                "--target-path",
                str(db_path.parent / f".dbt_target_{db_path.stem}"),
            ]
        )
    success = bool(resultat.success)
    if not success:
        if resultat.exception:  # échec avant tout nœud (connexion, parsing) : `result` est vide
            _out(f"  ✗ {' '.join(str(resultat.exception).split())}")
        # Surfacer les nœuds en échec : sinon le runner masque l'erreur dbt réelle
        # (OOM, data test, SQL) et le diagnostic exige de relancer dbt à la main.
        try:
            res = getattr(resultat, "result", None)
            for noeud in getattr(res, "results", res) or []:
                statut = str(getattr(noeud, "status", "")).lower()
                if "error" in statut or "fail" in statut:
                    nom = getattr(getattr(noeud, "node", None), "name", "?")
                    msg = " ".join(str(getattr(noeud, "message", "")).split())
                    _out(f"  ✗ {nom} [{statut}] — {msg}")
        except Exception:  # noqa: BLE001 — le diagnostic ne doit jamais masquer l'échec
            pass
    return success


def bilan(db_path: Path) -> None:
    """Comptes par table — brut et matérialisé."""
    import duckdb

    # Lecture-écriture : dbt vient d'écrire dans le même process, une connexion
    # read_only aurait une config DuckDB incompatible.
    con = duckdb.connect(str(db_path))
    lignes = con.execute(
        """
        select table_schema, table_name from information_schema.tables
        where table_name like 'raw_%' or table_name like 'flux_%' or table_name = 'releves'
        order by table_schema, table_name
        """
    ).fetchall()
    for schema, table in lignes:
        n = con.execute(f'select count(*) from "{schema}"."{table}"').fetchone()[0]
        _out(f"  {schema}.{table}: {n}")
    con.close()


def main() -> None:
    parseur = argparse.ArgumentParser(
        prog="python -m electricore.ingestion", description="Ingestion : SFTP → brut JSON → modèles dbt"
    )
    parseur.add_argument(
        "flux",
        nargs="+",
        help="'all', 'test' (2 fichiers/flux), 'rebuild' (dbt seul, zéro réseau), "
        "'resync' (re-télécharge tout) ou liste de flux",
    )
    parseur.add_argument(
        "--db", type=Path, default=None, help="base DuckDB cible (défaut : $DUCKDB__PATH ou la base de prod locale)"
    )
    parseur.add_argument("--max-files", type=int, default=None, help="limite de fichiers par flux")
    parseur.add_argument(
        "--resync",
        action="store_true",
        help="purge l'état incrémental des flux sélectionnés (drop_resources scopé au run) "
        "pour rejouer un curseur bloqué — n'a d'effet qu'avec une liste de flux, ex. « r67 --resync »",
    )
    args = parseur.parse_args()

    plan = interpreter_flux(args.flux, args.max_files, resync=args.resync)

    # Fail-fast par point d'entrée (ADR-0025) : rebuild ne touche ni SFTP ni AES.
    if plan.rebuild:
        runtime.valider(runtime.duckdb)
    else:
        runtime.valider(runtime.sftp, runtime.aes, runtime.duckdb)

    args.db = args.db or chemin_db_defaut()

    aveugles: list[str] = []
    non_relus: list[str] = []
    if plan.rebuild:
        _out(f"↻ Rebuild : re-matérialisation depuis le brut de {args.db} (zéro réseau)")
    else:
        debut = time.time()
        _out(f"🚀 Landing brut → {args.db}")
        stats = lander_brut(args.db, plan)
        aveugles = flux_aveugles(stats)
        non_relus = flux_non_relus(plan, stats)
        _out(f"⏱️  Landing : {time.time() - debut:.1f}s")

    debut = time.time()
    _out("🔨 dbt build")
    if not construire_dbt(args.db):
        # Si rien n'a été construit alors que des flux sont aveugles, la vraie cause est
        # en amont (un étage de la chaîne est resté sombre), pas dbt — surfacer le bon diagnostic.
        if aveugles:
            _out(_msg_flux_aveugles(aveugles))
        else:
            _out("❌ dbt build a échoué")
        sys.exit(1)
    _out(f"⏱️  dbt : {time.time() - debut:.1f}s")

    _out("📊 Bilan")
    bilan(args.db)

    # Escalade per-flux (ADR-0037 étendu) : un flux qui a des fichiers mais 0 document produit
    # — quel que soit l'étage resté sombre (déchiffrement, extraction ou linéarisation) — fait
    # échouer le job ; la surveillance bot alerte alors sur un job `failed`. Placé après le dbt
    # build pour que les flux sains continuent de couler malgré le flux aveugle.
    if non_relus:
        _out(
            f"❌ Resync : 0 fichier relu pour {', '.join(non_relus)} "
            "— curseur non purgé ou SFTP vide, vérifier flux_raw avant tout autre run"
        )
    if aveugles:
        _out(_msg_flux_aveugles(aveugles))
    if aveugles or non_relus:
        sys.exit(1)
    _out("✅ Terminé")
