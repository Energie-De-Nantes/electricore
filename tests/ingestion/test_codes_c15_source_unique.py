"""Source unique des codes C15 d'entrée et de sortie (#838, PRD #836, ADR-0035).

`core/models/evenements_c15.py` est le propriétaire unique des *entrées*, des *sorties* et
des *événements structurants* (leur union). Côté Python il est **importé** (pipelines,
builds, registre des loaders qui le réexporte) ; côté dbt il est **injecté** via les vars
`entrees_c15` / `sorties_c15`. Ces tests rougissent dès qu'une copie réapparaît ou dérive.
"""

import ast
import re
from pathlib import Path

import yaml

from electricore.core.models import evenements_c15
from electricore.core.models.evenements_c15 import ENTREES_C15, EVENEMENTS_STRUCTURANTS, SORTIES_C15

RACINE = Path(__file__).parents[2]
PAQUET = RACINE / "electricore"
PROJET_DBT = PAQUET / "ingestion" / "dbt"
CODES = {"PMES", "MES", "CFNE", "RES", "CFNS"}


def test_evenements_structurants_union_entrees_sorties():
    assert EVENEMENTS_STRUCTURANTS == ENTREES_C15 + SORTIES_C15


def test_import_public_des_loaders_reexporte_le_proprietaire():
    from electricore.core.loaders.duckdb import ENTREES_C15 as entrees_loader
    from electricore.core.loaders.duckdb import SORTIES_C15 as sorties_loader

    assert entrees_loader is ENTREES_C15
    assert sorties_loader is SORTIES_C15


def test_vars_dbt_egalent_les_codes_python():
    """Mêmes listes, même ordre : l'unique déclaration côté dbt."""
    variables = yaml.safe_load((PROJET_DBT / "dbt_project.yml").read_text())["vars"]

    assert variables["entrees_c15"] == list(ENTREES_C15)
    assert variables["sorties_c15"] == list(SORTIES_C15)


def test_aucune_copie_python_hors_proprietaire():
    """Aucun littéral de code d'entrée/sortie dans le paquet, hors du propriétaire."""
    proprietaire = Path(evenements_c15.__file__).resolve()
    copies = [
        f"{chemin.relative_to(RACINE)}:{noeud.lineno} {noeud.value!r}"
        for chemin in PAQUET.rglob("*.py")
        if chemin.resolve() != proprietaire
        for noeud in ast.walk(ast.parse(chemin.read_text(encoding="utf-8")))
        if isinstance(noeud, ast.Constant) and noeud.value in CODES
    ]
    assert not copies, f"codes C15 recopiés : {copies}"


def test_aucune_copie_sql_dans_dbt():
    """Les requêtes dbt lisent les vars : plus aucun code d'entrée/sortie en littéral SQL."""
    litteral = re.compile(r"'(?:" + "|".join(CODES) + r")'")
    copies = [
        f"{chemin.relative_to(RACINE)}:{n}"
        for chemin in PROJET_DBT.rglob("*.sql")
        if "target" not in chemin.parts and "dbt_packages" not in chemin.parts
        for n, ligne in enumerate(chemin.read_text(encoding="utf-8").splitlines(), 1)
        if litteral.search(ligne)
    ]
    assert not copies, f"codes C15 recopiés en SQL : {copies}"
