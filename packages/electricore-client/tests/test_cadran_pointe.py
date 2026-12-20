"""8ᵉ cadran pointe (ADR-0061, #819) : le client désérialise les champs pointe.

Pointe se déplie partout où la liste des cadrans se déplie côté serveur : registres
réels (`index_pointe_kwh`, entier) et énergies (`energie_pointe_kwh`, flottant, ADR-0034).
Absente (C5), elle reste à `None`.
"""

from __future__ import annotations

from electricore_client.models import (
    EstimationProvision,
    LignePeriodeEnergie,
    LigneReleve,
    ObjetReleve,
    PeriodeMeta,
)

_RELEVE_C4 = {
    "releve_id": "a1b2c3d4e5f60718",
    "date_releve": "2026-05-01T00:00:00+02:00",
    "nature_index": "réel",
    "index_hph_kwh": 1000,
    "index_pointe_kwh": 250,
}


def test_objet_releve_et_periode_meta_portent_la_pointe():
    periode = PeriodeMeta.model_validate(
        {
            "ref_situation_contractuelle": "RSC-C4",
            "pdl": "12345678909999",
            "mois_annee": "2026-05",
            "debut": "2026-05-01T00:00:00+02:00",
            "fin": "2026-06-01T00:00:00+02:00",
            "nb_jours": 31,
            "energie_pointe_kwh": 25.0,
            "releves_utilises": [_RELEVE_C4],
            "source_hash": "deadbeefcafe0001",
        }
    )

    assert periode.energie_pointe_kwh == 25.0
    assert periode.releves_utilises[0].index_pointe_kwh == 250
    assert isinstance(periode.releves_utilises[0].index_pointe_kwh, int)
    assert ObjetReleve.model_validate({**_RELEVE_C4, "index_pointe_kwh": None}).index_pointe_kwh is None


def test_lignes_de_chronologie_portent_la_pointe():
    releve = LigneReleve.model_validate(
        {"type_ligne": "releve", "date": "2026-05-01T00:00:00+02:00", "index_pointe_kwh": 250}
    )
    periode = LignePeriodeEnergie.model_validate(
        {"type_ligne": "periode_energie", "date": "2026-05-01T00:00:00+02:00", "energie_pointe_kwh": 25.0}
    )

    assert releve.index_pointe_kwh == 250
    assert periode.energie_pointe_kwh == 25.0


def test_estimation_provision_porte_la_pointe_et_la_laisse_vide_en_c5():
    socle = {
        "pdl": "12345678901234",
        "energie_base_kwh": 1200.0,
        "energie_base_mensuel_kwh": 100.0,
        "couverture_mois": 12.0,
        "couverture_suffisante": True,
        "profondeur_cadran": "base",
        "qualite": "réelle",
        "presence_regularisation": False,
        "signal_alertable": False,
    }

    c4 = EstimationProvision.model_validate({**socle, "energie_pointe_kwh": 120.0, "energie_pointe_mensuel_kwh": 10.0})
    c5 = EstimationProvision.model_validate(socle)

    assert (c4.energie_pointe_kwh, c4.energie_pointe_mensuel_kwh) == (120.0, 10.0)
    assert (c5.energie_pointe_kwh, c5.energie_pointe_mensuel_kwh) == (None, None)
