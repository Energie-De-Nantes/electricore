"""Garde-fou : `electricore/bot/` est un pur client HTTP de l'API.

Le bot traduit des commandes Telegram en appels HTTP et formate les réponses
([bot/CONTEXT.md](../../electricore/bot/CONTEXT.md), ADR-0009/0010). Il n'importe
ni la logique métier (`core/`, `integrations/`, `ingestion/`) ni l'intérieur de l'API
(`api.services`, `api.routers`). Trois imports sont tolérés,
délibérément (`TOLERATED_PREFIXES`) :

- `api.config` — la config partagée (le bot tourne dans le processus de l'API, ADR-0025) ;
- `api.models` — le **contrat de wire interne** (PRD #552, #639) : le bot parse les réponses
  au travers des mêmes classes pydantic que le serveur enforce (`response_model`). C'est
  l'interface que le bot traverse, pas l'intérieur de l'API. Pas de promotion vers
  `electricore_client` (contrat publié de la facturiste) : le modèle vit là où vit son
  consommateur le plus externe, et le bot est in-process (cf. `api/CONTEXT.md`) ;
- `electricore_client.models` — le **contrat publié** (PRD #552 amendé, #640) : pour un
  endpoint **bi-consommateur** déjà publié pour la facturiste (provision), le serveur enforce
  le modèle `electricore_client` et le bot parse au travers du même. Hors de
  `FORBIDDEN_PREFIXES` par nature, mais listé ici pour qu'un durcissement ne le casse pas
  par surprise.

Analyse statique via `ast` : couvre aussi les imports locaux aux fonctions
(c'est précisément ainsi que la violation #150 s'était glissée).
"""

import ast
from pathlib import Path

FORBIDDEN_PREFIXES: tuple[str, ...] = (
    "electricore.api.services",
    "electricore.api.routers",
    "electricore.core",
    "electricore.integrations",
    "electricore.ingestion",
)

# Tolérés délibérément (cf. docstring) : un durcissement de FORBIDDEN_PREFIXES vers
# `electricore.api` entier ne doit pas les casser par surprise.
TOLERATED_PREFIXES: tuple[str, ...] = (
    "electricore.api.config",
    "electricore.api.models",
    "electricore_client.models",
)

BOT_ROOT = Path(__file__).resolve().parents[2] / "electricore" / "bot"


def _collect_absolute_imports(path: Path) -> set[str]:
    """Retourne les noms de modules importés *absolument* par un fichier .py."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                modules.add(node.module)
    return modules


def _sous(module: str, prefixes: tuple[str, ...]) -> bool:
    return any(module == p or module.startswith(p + ".") for p in prefixes)


def _is_forbidden(module: str) -> bool:
    return _sous(module, FORBIDDEN_PREFIXES) and not _sous(module, TOLERATED_PREFIXES)


def test_interieur_d_api_reste_interdit() -> None:
    """La tolérance `api.models`/`api.config` n'ouvre pas l'intérieur de l'API au bot."""
    assert _is_forbidden("electricore.api.services.ingestion_service")


def test_le_bot_consomme_le_contrat_de_wire_interne() -> None:
    """Les handlers jobs/millésimes parsent au travers de `api.models` (#639) : la tolérance
    documente un usage réel, pas une hypothèse."""
    imports = _collect_absolute_imports(BOT_ROOT / "client.py")
    assert "electricore.api.models" in imports


def test_le_bot_consomme_le_contrat_publie() -> None:
    """La méthode provision parse au travers de `electricore_client.models` (#640) : la
    tolérance documente un usage réel, pas une hypothèse."""
    imports = _collect_absolute_imports(BOT_ROOT / "client.py")
    assert "electricore_client.models" in imports


def test_bot_est_pur_client_http() -> None:
    """Aucun fichier sous `electricore/bot/` n'importe métier ou intérieur d'API."""
    violations: list[tuple[str, str]] = []
    repo_root = BOT_ROOT.parents[1]
    for py_file in sorted(BOT_ROOT.rglob("*.py")):
        for module in _collect_absolute_imports(py_file):
            if _is_forbidden(module):
                violations.append((str(py_file.relative_to(repo_root)), module))

    assert not violations, "Imports interdits dans electricore/bot/ (pur client HTTP) :\n" + "\n".join(
        f"  {path}: {module}" for path, module in violations
    )
