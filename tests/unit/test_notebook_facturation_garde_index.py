"""Garde « index manquants » de `notebooks/facturation.py` : pas d'injection réelle tant
que les index de fin de mois manquent en masse (injections d'octobre à décembre 2026).

On extrait et exécute la vraie source (règle et cellule d'injection), sans importer le
notebook (son setup lit `.env` et appelle l'API).
"""

import ast
import contextlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pytest

_SOURCE = (Path(__file__).resolve().parents[2] / "notebooks" / "facturation.py").read_text()


def _fonction(nom: str, avec_parametre: str | None = None, **espace):
    """Fonction `nom` du notebook ; `avec_parametre` départage les cellules, toutes nommées `_`."""
    noeud = next(
        n
        for n in ast.parse(_SOURCE).body
        if isinstance(n, ast.FunctionDef)
        and n.name == nom
        and (avec_parametre is None or avec_parametre in [a.arg for a in n.args.args])
    )
    noeud.decorator_list = []
    espace["pl"] = pl
    exec(compile(ast.Module([noeud], []), "facturation.py", "exec"), espace)
    return espace[nom]


def _fact(commandes: list[tuple]) -> pl.DataFrame:
    """Deux lignes de facture par commande (abonnement + énergie), comme l'API."""
    schema = {
        "sale_order_id": pl.Int64,
        "x_lisse": pl.Boolean,
        "statut_communication": pl.Utf8,
        "qualite": pl.Utf8,
    }
    return pl.DataFrame([(i, *c) for i, c in enumerate(commandes) for _ in range(2)], schema=schema, orient="row")


_OK = (None, "communicante", "réelle")
_MANQUE = (None, "communicante", "incalculable")


@pytest.mark.parametrize(
    "commandes,attendu",
    [
        ([_OK] * 3, (0, 3, False)),
        # Cas isolés : on avertit, on ne bloque pas (5 % pile compris).
        ([_OK] * 19 + [_MANQUE], (1, 20, False)),
        # Novembre 2026 : 54 sur ~700, le R64 n'était pas ingéré.
        ([_OK] * 650 + [_MANQUE] * 54, (54, 704, True)),
        # Décembre 2026 : la borne R151 elle-même manquait.
        ([_OK] * 20 + [_MANQUE] * 694, (694, 714, True)),
        # Hors compte : lissés, non-communicants (incalculables par nature), sans correspondance Enedis.
        (
            [
                _OK,
                (True, "communicante", "incalculable"),
                (None, "non_communicante", "incalculable"),
                (None, None, None),
            ],
            (0, 1, False),
        ),
        ([], (0, 0, False)),
    ],
)
def test_index_manquants(commandes, attendu):
    assert _fonction("index_manquants")(_fact(commandes)) == attendu


class _Arret(Exception):
    pass


def _stop(condition, _message=None):
    if condition:
        raise _Arret


@pytest.mark.parametrize(
    "en_masse,forcer,simulation,ecrit",
    [
        (True, False, False, False),  # le seul cas bloqué
        (True, True, False, True),
        (True, False, True, True),  # la simulation passe toujours
        (False, False, False, True),
    ],
)
def test_cellule_d_injection(en_masse, forcer, simulation, ecrit):
    """Exécute la vraie cellule d'injection, avec un OdooWriter factice."""
    writer = MagicMock()
    case = lambda valeur: SimpleNamespace(value=valeur)  # noqa: E731
    mo = SimpleNamespace(stop=_stop, md=str, callout=lambda *a, **k: None)
    cellule = _fonction("_", avec_parametre="index_manquants_en_masse", mo=mo, config={})

    with contextlib.suppress(_Arret):
        cellule(
            OdooWriter=writer,
            forcer_injection=case(forcer),
            index_manquants_en_masse=en_masse,
            invoices_records=[],
            lines_records=[],
            orders_records=[],
            run_button=case(True),
            sim_mode=case(simulation),
        )

    assert writer.called is ecrit


@pytest.mark.parametrize(
    "categorie,qualite,quantite_enedis,x_lisse,ecrite",
    [
        ("HP", "incalculable", 0.0, None, False),  # jamais de 0 gravé faute d'index
        ("Abonnements", "incalculable", 30.0, None, True),  # les jours restent justes
        ("HP", "réelle", 0.0, None, True),  # vrai 0 mesuré
        ("Base", "estimée", 12.0, False, True),
        ("Base", "réelle", 12.0, True, False),
        ("Base", None, None, None, False),
    ],
)
def test_lignes_injectees(categorie, qualite, quantite_enedis, x_lisse, ecrite):
    cellule = next(
        n
        for n in ast.parse(_SOURCE).body
        if isinstance(n, ast.FunctionDef) and not n.args.args and "filtre_a_injecter =" in ast.unparse(n)
    )
    cellule.decorator_list = []
    espace = {"pl": pl}
    exec(compile(ast.Module([cellule], []), "facturation.py", "exec"), espace)
    (filtre,) = espace["_"]()

    ligne = pl.DataFrame(
        [(categorie, qualite, quantite_enedis, x_lisse)],
        schema={
            "categorie_produit": pl.Utf8,
            "qualite": pl.Utf8,
            "quantite_enedis": pl.Float64,
            "x_lisse": pl.Boolean,
        },
        orient="row",
    )
    assert len(ligne.filter(filtre)) == int(ecrite)
