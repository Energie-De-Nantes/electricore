"""Service du cockpit des affaires SGE (`api/services/affaires_service.py`, #641).

La logique métier de `GET /perimetre/affaires` (exclusion AME par défaut, filtre
`origine`, tri par ancienneté) vit dans le service ; le router ne fait que du transport.
Sortie = le contrat de wire interne `AffaireOuverte` (PRD #552).
"""

from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl

from electricore.api.models import AffaireOuverte
from electricore.api.services.affaires_service import lister_affaires_ouvertes

PARIS = ZoneInfo("Europe/Paris")
MAINTENANT = datetime(2024, 12, 31, 12, tzinfo=PARIS)


def _jalon(aid, *, origine="initiee", prestation="CFN", jour=20, statut="COURS"):
    return {
        "affaire_id": aid,
        "origine": origine,
        "prestation": prestation,
        "prestation_libelle": prestation,
        "statut": statut,
        "pdl": "99000000000017",
        "segment": "C5",
        "jalon_num": 1,
        "jalon_date_heure": datetime(2024, 11, jour, 9, tzinfo=PARIS),
        "affaire_etat": "DMTR",
        "affaire_etat_libelle": "Demande transmise",
        "est_reclamation": prestation is None,
    }


def _jalons() -> pl.DataFrame:
    return pl.DataFrame(
        [
            _jalon("RECENTE", jour=25),
            _jalon("ANCIENNE", jour=2),
            _jalon("RECUE", origine="recue", jour=10),
            _jalon("AME1", prestation="AME", jour=1),
            _jalon("SOLDEE", jour=1, statut="TERMN"),
        ]
    )


def test_rend_des_affaires_ouvertes_typees_triees_par_anciennete_hors_ame():
    affaires = lister_affaires_ouvertes(_jalons(), maintenant=MAINTENANT)

    assert all(isinstance(a, AffaireOuverte) for a in affaires)
    assert [a.affaire_id for a in affaires] == ["ANCIENNE", "RECUE", "RECENTE"]
    assert affaires[0].anciennete_jours > affaires[-1].anciennete_jours


def test_inclure_ame_reintegre_les_souscriptions_de_flux():
    ids = [a.affaire_id for a in lister_affaires_ouvertes(_jalons(), maintenant=MAINTENANT, inclure_ame=True)]

    assert ids == ["AME1", "ANCIENNE", "RECUE", "RECENTE"]


def test_filtre_origine_garde_les_seules_affaires_recues():
    affaires = lister_affaires_ouvertes(_jalons(), maintenant=MAINTENANT, origine="recue")

    assert [a.affaire_id for a in affaires] == ["RECUE"]


def test_aucune_affaire_ouverte_rend_une_liste_vide():
    assert lister_affaires_ouvertes(_jalons().filter(pl.col("statut") == "TERMN"), maintenant=MAINTENANT) == []
