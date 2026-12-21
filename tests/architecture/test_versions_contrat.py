"""Garde-fou : chaque version de contrat typé est déclarée une seule fois, dans le client (#837, ADR-0043).

Le serveur lit les `CONTRAT_VERSION_*` du paquet client au lieu de les redéclarer : un
oubli d'un côté produirait sinon une erreur de version en production. Analyse statique :
aucune affectation d'un littéral à un nom `CONTRAT_VERSION*` dans le moteur.
"""

import ast
from pathlib import Path

MOTEUR = Path(__file__).resolve().parents[2] / "electricore"


def test_le_moteur_ne_declare_aucune_version_de_contrat():
    declarations = []
    for chemin in MOTEUR.rglob("*.py"):
        for noeud in ast.walk(ast.parse(chemin.read_text(encoding="utf-8"))):
            if isinstance(noeud, ast.Assign):
                cibles = noeud.targets
            elif isinstance(noeud, ast.AnnAssign):
                cibles = [noeud.target]
            else:
                continue
            if isinstance(noeud.value, ast.Constant):
                for cible in cibles:
                    if isinstance(cible, ast.Name) and cible.id.startswith("CONTRAT_VERSION"):
                        declarations.append(f"{chemin.relative_to(MOTEUR)}:{noeud.lineno} {cible.id}")

    assert not declarations, f"versions de contrat à lire dans electricore_client.models : {declarations}"
