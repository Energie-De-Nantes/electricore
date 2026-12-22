"""Vérifie que le wheel force-inclut les notebooks opérateur (accès dev assumé, #414).

`uv build` doit produire un wheel `electricore` qui CONTIENT `accueil.py`,
`facturation.py` et `injection_rsc.py` sous `electricore/_operator_notebooks/`,
tandis que les sources restent dans `notebooks/` (aucun déplacement).

Test lent : construit réellement le wheel via `uv build` en sous-process.
"""

import ast
import importlib.util
import shutil
import subprocess
import zipfile
from pathlib import Path

import pytest

# Racine du dépôt (ce fichier est tests/integration/…).
_RACINE = Path(__file__).resolve().parents[2]

# Sources attendues, et leur emplacement embarqué dans le wheel.
# `accueil.py` est la page de liens : sans elle, l'opérateur ne peut atteindre
# qu'un seul notebook (le middleware de dossier dynamique n'expose pas d'index).
_NOTEBOOKS = ("accueil.py", "facturation.py", "injection_rsc.py")
_PREFIXE_EMBARQUE = "electricore/_operator_notebooks"

# Notebooks Odoo gardés par la garde de sécurité (simulation + mo.stop). L'accueil
# n'écrit rien et n'a donc pas cette garde — il est exclu de ce sous-ensemble.
_NOTEBOOKS_GARDES = ("facturation.py", "injection_rsc.py")


def _est_erreur_reseau(stderr: str) -> bool:
    """Vrai si l'échec de build vient d'une indisponibilité réseau (hors-ligne)."""
    indices = ("dns error", "name resolution", "failed to lookup address", "Temporary failure in name")
    bas = stderr.lower()
    return any(indice.lower() in bas for indice in indices)


def test_sources_restent_dans_notebooks():
    """Les notebooks ne sont PAS déplacés : ils restent dans notebooks/."""
    for nom in _NOTEBOOKS:
        assert (_RACINE / "notebooks" / nom).is_file()


@pytest.mark.parametrize("nom", _NOTEBOOKS)
def test_imports_des_notebooks_couverts_par_nos_dependances(nom):
    """Un notebook n'importe que des modules installés : numpy n'arrivait que par plotly."""
    arbre = ast.parse((_RACINE / "notebooks" / nom).read_text(encoding="utf-8"))
    modules = {alias.name for n in ast.walk(arbre) if isinstance(n, ast.Import) for alias in n.names}
    modules |= {n.module for n in ast.walk(arbre) if isinstance(n, ast.ImportFrom) and n.module}
    racines = {m.split(".")[0] for m in modules} - {"marimo"}  # extra `notebooks`, absent de la CI
    assert not [m for m in sorted(racines) if importlib.util.find_spec(m) is None]


@pytest.mark.parametrize("nom", _NOTEBOOKS_GARDES)
def test_garde_de_securite_des_notebooks_intacte(nom):
    """Mode simulation `value=True` par défaut + écriture gardée par `mo.stop(run_button)`.

    Le lanceur ne touche pas aux notebooks : cette garde doit rester en place
    (sinon une écriture Odoo pourrait partir sans validation explicite).
    """
    source = (_RACINE / "notebooks" / nom).read_text()
    # Mode simulation activé par défaut (aucune écriture réelle tant que l'opérateur
    # ne le décoche pas explicitement).
    assert 'mo.ui.checkbox(label="Mode simulation' in source
    assert "value=True" in source
    # L'écriture OdooWriter est gardée derrière le bouton (mo.stop court-circuite
    # tant que le bouton n'est pas cliqué).
    assert "mo.stop(not run_button.value" in source
    assert "OdooWriter(config=config" in source


# Noms de colonnes RETIRÉS de la sortie de `lignes_factures_du_mois` par le refactor
# breaking `ecaa930` (wire-up facturation api/services) : `x_ref_situation_contractuelle`
# → `ref_situation_contractuelle`, `name_product_category` → `categorie_produit`. Le
# notebook `facturation.py` consomme `fact_mois` (`client.facturation`), qui porte les
# noms RENOMMÉS via le passe-plat de `rapprocher`. Référencer un nom pré-rename = le
# drift qui a cassé le notebook 13 jours sans détection (#417). Ces deux noms n'ont
# aucun homonyme légitime dans `facturation.py` (à la différence de `quantity`/`a_facturer`,
# qui sont des champs d'écriture Odoo valides) → ils sont sûrement interdits.
_COLONNES_PRE_RENAME_INTERDITES_FACTURATION = (
    "name_product_category",
    "x_ref_situation_contractuelle",
)


@pytest.mark.parametrize("colonne_retiree", _COLONNES_PRE_RENAME_INTERDITES_FACTURATION)
def test_facturation_ne_reference_pas_de_colonne_pre_rename(colonne_retiree):
    """`facturation.py` ne référence que les noms post-rename du contrat `fact_mois` (#417).

    Anti-drift : un refactor `core` qui renomme une sortie consommée par le notebook
    doit casser CE test, pas l'opérateur. Garde **purement statique** (texte source) —
    n'exécute jamais le notebook, n'instancie aucun `OdooWriter`, n'ouvre aucune
    connexion Odoo (cf. la garde de sécurité ci-dessus : zéro écriture en prod).
    """
    source = (_RACINE / "notebooks" / "facturation.py").read_text()
    assert colonne_retiree not in source, (
        f"`facturation.py` référence `{colonne_retiree}`, retiré de la sortie de "
        f"`lignes_factures_du_mois` (refactor api/services). Utiliser le nom post-rename "
        f"porté par `fact_mois` (`client.facturation`) — cf. #417."
    )


# --- Accueil : ordre d'usage explicite (réconciliation RSC → facturation, #423) ---
# Garde purement statique sur la source de `accueil.py` (page de liens, sans
# exécution ni Odoo). Un opérateur qui lance `facturation` AVANT d'avoir réconcilié
# les RSC du mois obtient un 503 « ingestion en cours » trompeur (la vraie cause :
# `ref_situation_contractuelle` NULL refusé par `LignesFacture`). L'accueil doit
# désamorcer le piège en présentant l'ordre d'usage.
_LIEN_RECONCILIATION_RSC = "/apps/injection_rsc"
_LIEN_FACTURATION = "/apps/facturation"


def test_accueil_presente_reconciliation_rsc_avant_facturation():
    """`accueil.py` liste la réconciliation RSC AVANT la facturation (ordre d'usage, #423)."""
    source = (_RACINE / "notebooks" / "accueil.py").read_text()
    assert _LIEN_RECONCILIATION_RSC in source and _LIEN_FACTURATION in source
    assert source.index(_LIEN_RECONCILIATION_RSC) < source.index(_LIEN_FACTURATION), (
        "L'accueil doit présenter la réconciliation RSC (injection_rsc) avant la "
        "facturation : la facturation dépend des RSC réconciliées (#423)."
    )


def test_accueil_explique_la_dependance_facturation_rsc():
    """`accueil.py` énonce que la facturation DÉPEND de la réconciliation RSC (#423).

    Sans cette phrase, l'opérateur qui voit le 503 « ingestion en cours » attend une
    ingestion sans rapport au lieu de lancer la réconciliation. La garde vérifie la
    présence d'un énoncé de dépendance, pas une formulation exacte (survie au reword).
    """
    source = (_RACINE / "notebooks" / "accueil.py").read_text().lower()
    assert "dépend" in source, (
        "L'accueil doit énoncer explicitement que la facturation dépend de la réconciliation RSC préalable (#423)."
    )


def test_accueil_numerote_les_etapes_dans_l_ordre():
    """`accueil.py` numérote les deux étapes : 1. réconciliation RSC, 2. facturation (#423).

    La numérotation rend la séquence d'usage non-ambiguë. Les marqueurs `"N. "`
    (chiffre-point-espace) évitent toute collision avec la chaîne de version
    (`"0.21.1"`) ; les positions sont ancrées sur les URLs des liens (survie au
    renommage des libellés).
    """
    source = (_RACINE / "notebooks" / "accueil.py").read_text()
    assert "1. " in source and "2. " in source, "L'accueil doit numéroter les étapes (#423)."
    assert (
        source.index("1. ")
        < source.index(_LIEN_RECONCILIATION_RSC)
        < source.index("2. ")
        < source.index(_LIEN_FACTURATION)
    ), "Étape 1 = réconciliation RSC, étape 2 = facturation, dans cet ordre (#423)."


@pytest.mark.slow
def test_wheel_contient_les_notebooks_operateur(tmp_path: Path):
    """`uv build --wheel` produit un wheel electricore contenant les 3 notebooks."""
    if shutil.which("uv") is None:
        pytest.skip("uv indisponible : build du wheel non testable")

    def _build(*extra: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["uv", "build", "--wheel", "--out-dir", str(tmp_path), *extra],
            cwd=_RACINE,
            capture_output=True,
            text=True,
        )

    # CI a le réseau ; en bac-à-sable hors-ligne, le cache uv est déjà chaud →
    # repli --offline. Un échec qui reste réseau/DNS est environnemental → skip,
    # pas un faux négatif sur le force-include.
    resultat = _build()
    if resultat.returncode != 0 and _est_erreur_reseau(resultat.stderr):
        resultat = _build("--offline")
    if resultat.returncode != 0:
        if _est_erreur_reseau(resultat.stderr):
            pytest.skip(f"uv build indisponible hors-ligne (réseau requis) :\n{resultat.stderr}")
        pytest.fail(f"uv build a échoué :\n{resultat.stderr}")

    wheels = list(tmp_path.glob("electricore-*.whl"))
    assert len(wheels) == 1, f"attendu 1 wheel electricore, trouvé : {wheels}"

    noms = zipfile.ZipFile(wheels[0]).namelist()
    for nom in _NOTEBOOKS:
        attendu = f"{_PREFIXE_EMBARQUE}/{nom}"
        assert attendu in noms, f"{attendu} absent du wheel (présents : {noms[:20]})"

    # Le wheel ne livre QUE le package electricore (pas le client en workspace).
    assert not [n for n in noms if n.startswith("packages/")]
