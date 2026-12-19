"""Tests du client `sante` (GET, sans serveur, #786, ADR-0060)."""

from __future__ import annotations

import datetime as dt

import httpx
import pytest
from electricore_client import ElectricoreClient, Signalement
from electricore_client.exceptions import ContractVersionError
from pydantic import ValidationError

SIGNALEMENT = {
    "code": "borne_manquante",
    "sujet": {"type": "contrat_mois", "ref_situation_contractuelle": "A", "mois": "2026-11-01", "champ_futur": 1},
    "mesures": {"dates_bornes": ["2026-12-01"], "dernier_releve_contrat": None},
}
REPONSE = {
    "contract_version": 1,
    "mois": "2026-11-01",
    "signalements": [SIGNALEMENT, {"code": "code_futur", "sujet": {"type": "parc"}, "mesures": {"n": 3}}],
}


def _client(reponse: httpx.Response, recues: list | None = None) -> ElectricoreClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if recues is not None:
            recues.append((request.url.path, dict(request.url.params)))
        return reponse

    http = httpx.Client(transport=httpx.MockTransport(handler))
    return ElectricoreClient(url="http://testserver", api_key="key", http_client=http)


def test_sante_type_les_signalements_et_passe_les_filtres():
    recues: list = []
    client = _client(httpx.Response(200, json=REPONSE, headers={"X-Contract-Version": "1"}), recues)
    sante = client.sante(mois="2026-11-01", sujet="contrat_mois")

    assert recues == [("/sante", {"mois": "2026-11-01", "sujet": "contrat_mois"})]
    assert sante.mois == dt.date(2026, 11, 1)
    borne, futur = sante.signalements
    assert (borne.code, borne.sujet.type, borne.sujet.ref_situation_contractuelle) == (
        "borne_manquante",
        "contrat_mois",
        "A",
    )
    assert borne.sujet.mois == dt.date(2026, 11, 1)
    assert borne.mesures == {"dates_bornes": ["2026-12-01"], "dernier_releve_contrat": None}
    # Un code inconnu du lecteur reste un signalement lisible.
    assert (futur.code, futur.mesures) == ("code_futur", {"n": 3})


def test_sujet_hors_de_la_liste_fermee_refuse():
    with pytest.raises(ValidationError):
        Signalement.model_validate({**SIGNALEMENT, "sujet": {"type": "humeur"}})


def test_garde_de_version():
    with pytest.raises(ContractVersionError):
        _client(httpx.Response(200, json=REPONSE, headers={"X-Contract-Version": "0"})).sante()
