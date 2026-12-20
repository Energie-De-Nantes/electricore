"""Vérification `classe_sans_cadran` (#814, ADR-0061) : lue dans le mart `mesures_par_classe`.

DataFrames construits à la main, à la forme du mart (une ligne par mesure × côté ×
calendrier × classe, `cadran` nul quand la classe n'a pas de correspondance). PDL fictifs.
"""

import polars as pl

from electricore.core.sante import Lectures
from electricore.core.sante.signalement import Sujet
from electricore.core.sante.verifications import classe_sans_cadran as _classe_sans_cadran


def classe_sans_cadran(mesures: pl.DataFrame):
    return _classe_sans_cadran(Lectures(mesures_sans_cadran=mesures))


def _mesures(*lignes: tuple[str, str, str, str, str, str | None, int | None]) -> pl.DataFrame:
    """(flux, pdl, cote, id_calendrier, classe_temporelle, cadran, valeur)."""
    return pl.DataFrame(
        lignes,
        schema={
            "flux": pl.Utf8,
            "pdl": pl.Utf8,
            "cote": pl.Utf8,
            "id_calendrier": pl.Utf8,
            "classe_temporelle": pl.Utf8,
            "cadran": pl.Utf8,
            "valeur": pl.Int64,
        },
        orient="row",
    )


def test_classe_distributeur_sans_cadran_un_signalement_par_flux_avec_ses_comptes():
    mesures = _mesures(
        ("R151", "99000000000001", "distributeur", "DI000001", "BASE", "base", 1200),
        ("R151", "99000000000002", "distributeur", "DN999999", "INCONNU", None, 300),
        ("R151", "99000000000002", "distributeur", "DN999999", "INCONNU", None, 310),
        ("R151", "99000000000003", "distributeur", "DN999999", "INCONNU", None, 40),
        ("R151", "99000000000003", "distributeur", "DN999999", "THN", None, 50),
    )

    (signalement,) = classe_sans_cadran(mesures)

    assert signalement.code == "classe_sans_cadran"
    assert signalement.sujet == Sujet(type="flux", flux="R151")
    assert signalement.mesures == {
        "classes": [
            {"id_calendrier": "DN999999", "classe_temporelle": "INCONNU", "n_valeurs": 3, "n_pdl": 2},
            {"id_calendrier": "DN999999", "classe_temporelle": "THN", "n_valeurs": 1, "n_pdl": 1},
        ]
    }


def test_classe_fournisseur_sans_cadran_rien():
    """La liste fournisseur est ouverte par nature (HPSEM, HCWE…) : pas de bruit."""
    mesures = _mesures(
        ("R151", "99000000000001", "distributeur", "DI000003", "HPB", "hpb", 1200),
        ("R151", "99000000000001", "fournisseur", "FC000001", "HPSEM", None, 800),
        ("R151", "99000000000001", "fournisseur", "FC000001", "HCWE", None, 400),
    )

    assert classe_sans_cadran(mesures) == []


def test_valeur_vide_pas_comptee():
    """Un relevé aux index vides (autre cause) n'est pas une classe sans cadran."""
    mesures = _mesures(("R151", "99000000000001", "distributeur", "DN999999", "INCONNU", None, None))

    assert classe_sans_cadran(mesures) == []


def test_rien_a_dire_liste_vide():
    assert classe_sans_cadran(_mesures(("R151", "99000000000001", "distributeur", "DI000001", "BASE", "base", 1))) == []
    assert classe_sans_cadran(_mesures()) == []
