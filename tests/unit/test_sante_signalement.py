"""Le type `Signalement` : sujet dans une liste fermée, identité (code, sujet) (#786, ADR-0060)."""

import datetime as dt

import pytest
from electricore_client.models import TypeSujet

from electricore.core.sante import SUJETS, Signalement, Sujet


def test_sujet_hors_de_la_liste_fermee_refuse():
    with pytest.raises(ValueError, match="humeur"):
        Sujet(type="humeur")


def test_liste_fermee_identique_dans_le_contrat_d_echange():
    assert SUJETS == TypeSujet.__args__


def test_identite_code_et_sujet():
    def sujet():
        return Sujet(type="contrat_mois", ref_situation_contractuelle="RSC-1", mois=dt.date(2026, 11, 1))

    assert sujet() == sujet()
    assert len({("borne_manquante", sujet()), ("borne_manquante", sujet())}) == 1
    assert Signalement("borne_manquante", sujet(), {"n": 1}).sujet == sujet()
