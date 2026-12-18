"""État Enedis d'un contrat et formule du mois (`core/pipelines/etat_enedis.py`, #783, ADR-0059)."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import polars as pl

from electricore.core.pipelines.etat_enedis import ajouter_formule_du_mois, etat_contrats, points_sans_contrat

PARIS = ZoneInfo("Europe/Paris")

SCHEMA = {
    "ref_situation_contractuelle": pl.Utf8,
    "pdl": pl.Utf8,
    "date_evenement": pl.Datetime("us", "Europe/Paris"),
    "evenement_declencheur": pl.Utf8,
    "formule_tarifaire_fournisseur": pl.Utf8,
    "puissance_souscrite_kva": pl.Float64,
    "niveau_ouverture_services": pl.Utf8,
    "segment_clientele": pl.Utf8,
    "type_compteur": pl.Utf8,
    "num_compteur": pl.Utf8,
    "ref_demandeur": pl.Utf8,
    "code_postal": pl.Utf8,
}


def _evt(rsc, jour, code, option="base", puissance=6.0, niveau="2", heure=(0, 1), **kw):
    return {
        "ref_situation_contractuelle": rsc,
        "pdl": f"PDL-{rsc}",
        "date_evenement": datetime(*jour, *heure, tzinfo=PARIS),
        "evenement_declencheur": code,
        "formule_tarifaire_fournisseur": option,
        "puissance_souscrite_kva": puissance,
        "niveau_ouverture_services": niveau,
        "segment_clientele": "C5",
        "type_compteur": "CCB",
        "num_compteur": "C1",
        "ref_demandeur": "REF-1",
        "code_postal": "00000",
        **kw,
    }


def _c15(*evenements) -> pl.DataFrame:
    return pl.DataFrame(list(evenements), schema=SCHEMA)


def _etat(c15, rsc):
    (ligne,) = etat_contrats(c15, [rsc]).to_dicts()
    return ligne


def test_etat_courant_et_dates_des_derniers_changements():
    c15 = _c15(
        _evt("A", (2025, 1, 10), "MES"),
        _evt("A", (2025, 3, 5), "MCT", puissance=9.0),
        _evt("A", (2025, 6, 7), "MCF", option="hp_hc", puissance=9.0, num_compteur="C2"),
    )

    assert _etat(c15, "A") == {
        "ref_situation_contractuelle": "A",
        "connue": True,
        "pdl": "PDL-A",
        "puissance_souscrite_kva": 9.0,
        "date_changement_puissance": date(2025, 3, 5),
        "formule_tarifaire_fournisseur": "hp_hc",
        "date_changement_formule_fournisseur": date(2025, 6, 7),
        "date_entree": date(2025, 1, 10),
        "date_sortie": None,
        "evenement_sortie": None,
        "segment_clientele": "C5",
        "type_compteur": "CCB",
        "num_compteur": "C2",
        "statut_communication": "communicante",
    }


def test_sortie_datee_et_nommee():
    etat = _etat(_c15(_evt("A", (2025, 1, 10), "CFNE"), _evt("A", (2025, 6, 7), "CFNS")), "A")
    assert (etat["date_sortie"], etat["evenement_sortie"]) == (date(2025, 6, 7), "CFNS")


def test_rsc_inconnue_rendue_comme_telle_et_ordre_de_la_requete_garde():
    etats = etat_contrats(_c15(_evt("A", (2025, 1, 10), "MES")), ["Z", "A", "Z"])
    assert etats["ref_situation_contractuelle"].to_list() == ["Z", "A"]
    assert etats["connue"].to_list() == [False, True]
    assert all(
        v is None for k, v in etats.row(0, named=True).items() if k not in ("ref_situation_contractuelle", "connue")
    )


def test_option_absente_reste_vide_et_n_est_pas_un_changement():
    """Compteur non communicant, puis calendrier posé : rien de connu avant, donc rien de changé."""
    nc = _evt("A", (2025, 1, 10), "MES", option=None, niveau="0")
    avant = _etat(_c15(nc), "A")
    assert (avant["formule_tarifaire_fournisseur"], avant["statut_communication"]) == (None, "non_communicante")

    apres = _etat(_c15(nc, _evt("A", (2025, 2, 1), "CMAT", option="hp_hc")), "A")
    assert (apres["formule_tarifaire_fournisseur"], apres["date_changement_formule_fournisseur"]) == ("hp_hc", None)

    # Enedis cesse de donner la formule : la dernière connue n'est pas reconduite.
    perdue = _etat(_c15(_evt("A", (2025, 1, 10), "MES"), _evt("A", (2025, 2, 1), "CMAT", option=None)), "A")
    assert perdue["formule_tarifaire_fournisseur"] is None


def test_entree_hors_de_nos_donnees_reste_vide():
    """Premier événement reçu = une modification : la vraie date d'entrée est inconnue."""
    assert _etat(_c15(_evt("A", (2025, 3, 5), "MCT")), "A")["date_entree"] is None


def test_points_sans_contrat_en_service_et_non_cites():
    c15 = _c15(
        _evt("CITE", (2025, 1, 10), "MES"),
        _evt("OUBLI", (2025, 1, 10), "CFNE", ref_demandeur="REF-9", code_postal="11111"),
        _evt("OUBLI", (2025, 2, 10), "MCT", ref_demandeur="AUTRE", code_postal="11111"),
        _evt("SORTI", (2025, 1, 10), "MES"),
        _evt("SORTI", (2025, 2, 10), "RES"),
        _evt("FUTUR", (2025, 9, 1), "MES"),
    )
    points = points_sans_contrat(c15, ["CITE"], date(2025, 6, 1))
    assert points.to_dicts() == [
        {
            "ref_situation_contractuelle": "OUBLI",
            "pdl": "PDL-OUBLI",
            "date_entree": date(2025, 1, 10),
            "evenement_entree": "CFNE",
            "ref_demandeur": "REF-9",  # celle de l'entrée, pas de la dernière modification
            "code_postal": "11111",
        }
    ]


# --- Formule du mois (méta-périodes) -------------------------------------------------


def _periode(debut, fin, rsc="A") -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "ref_situation_contractuelle": [rsc],
            "debut": [datetime(*debut, tzinfo=PARIS)],
            "fin": [datetime(*fin, tzinfo=PARIS)],
        }
    )


def _option(c15, debut, fin) -> tuple:
    ligne = ajouter_formule_du_mois(_periode(debut, fin), c15).collect().row(0, named=True)
    return (
        ligne["formule_tarifaire_fournisseur"],
        ligne["date_changement_formule_fournisseur"],
        ligne["nouvelle_formule_tarifaire_fournisseur"],
    )


CHANGEMENT_LE_15_MARS = _c15(_evt("A", (2025, 1, 10), "MES"), _evt("A", (2025, 3, 15), "MCF", option="hp_hc"))


def test_changement_en_cours_de_mois_garde_l_option_du_premier_et_le_signale():
    assert _option(CHANGEMENT_LE_15_MARS, (2025, 3, 1), (2025, 4, 1)) == ("base", date(2025, 3, 15), "hp_hc")


def test_mois_voisins_du_changement_ne_signalent_rien():
    """Février ne connaît pas le futur ; avril part de la nouvelle formule."""
    assert _option(CHANGEMENT_LE_15_MARS, (2025, 2, 1), (2025, 3, 1)) == ("base", None, None)
    assert _option(CHANGEMENT_LE_15_MARS, (2025, 4, 1), (2025, 5, 1)) == ("hp_hc", None, None)


def test_changement_le_premier_du_mois_vaut_pour_tout_le_mois():
    """Enedis date le changement du 1er à 00:01, après la borne de minuit : c'est bien la formule du 1er."""
    c15 = _c15(_evt("A", (2025, 1, 10), "MES"), _evt("A", (2025, 3, 1), "MCF", option="hp_hc"))
    assert _option(c15, (2025, 3, 1), (2025, 4, 1)) == ("hp_hc", None, None)
    assert _option(c15, (2025, 2, 1), (2025, 3, 1)) == ("base", None, None)


def test_entree_en_cours_de_mois_prend_l_option_de_l_entree():
    c15 = _c15(_evt("A", (2025, 3, 10), "MES", option="hp_hc"), _evt("A", (2025, 3, 20), "MCF"))
    assert _option(c15, (2025, 3, 10), (2025, 4, 1)) == ("hp_hc", date(2025, 3, 20), "base")


def test_plusieurs_changements_rendent_le_dernier():
    c15 = _c15(
        _evt("A", (2025, 1, 10), "MES"),
        _evt("A", (2025, 3, 10), "MCF", option="hp_hc"),
        _evt("A", (2025, 3, 20), "MCF", option="base"),
    )
    assert _option(c15, (2025, 3, 1), (2025, 4, 1)) == ("base", date(2025, 3, 20), "base")


def test_aller_retour_dans_la_journee_n_est_pas_un_changement():
    c15 = _c15(
        _evt("A", (2025, 1, 10), "MES"),
        _evt("A", (2025, 3, 10), "MCF", option="hp_hc", heure=(9, 0)),
        _evt("A", (2025, 3, 10), "MCF", option="base", heure=(10, 0)),
    )
    assert _option(c15, (2025, 3, 1), (2025, 4, 1)) == ("base", None, None)


def test_option_inconnue_au_premier_reste_vide():
    c15 = _c15(_evt("A", (2025, 1, 10), "MES", option=None, niveau="0"))
    assert _option(c15, (2025, 3, 1), (2025, 4, 1)) == (None, None, None)
