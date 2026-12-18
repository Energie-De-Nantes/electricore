"""Tests du client `etat_enedis` (POST RPC, sans serveur, #783, ADR-0059)."""

from __future__ import annotations

import json

import httpx
import pytest
from electricore_client import ElectricoreClient, IngestionEnCours, PreconditionNonRemplie
from electricore_client.exceptions import ContractVersionError

REPONSE = {
    "contract_version": 1,
    "contrats": [
        {
            "ref_situation_contractuelle": "A",
            "connue": True,
            "formule_tarifaire_fournisseur": None,
            "date_entree": "2025-01-10",
        },
        {"ref_situation_contractuelle": "Z", "connue": False},
    ],
    "points_sans_contrat": [{"ref_situation_contractuelle": "B", "pdl": "PDL-B", "champ_futur": 1}],
    "mois": {"mois": "2025-03-01", "nb_communicants": 4, "nb_incalculables": 1, "part_incalculable": 0.25},
}


def _client(reponse: httpx.Response, recues: list | None = None) -> ElectricoreClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if recues is not None:
            recues.append((request.url.path, json.loads(request.content)))
        return reponse

    http = httpx.Client(transport=httpx.MockTransport(handler))
    return ElectricoreClient(url="http://testserver", api_key="key", http_client=http)


def test_etat_enedis_type_et_envoie_le_lot():
    recues: list = []
    etat = _client(httpx.Response(200, json=REPONSE, headers={"X-Contract-Version": "1"}), recues).etat_enedis(
        ["A", "Z"]
    )

    assert recues == [("/perimetre/etat-enedis", {"rsc": ["A", "Z"]})]
    assert etat.contrats[0].date_entree.isoformat() == "2025-01-10"
    assert etat.contrats[0].formule_tarifaire_fournisseur is None
    assert not etat.contrats[1].connue
    assert etat.points_sans_contrat[0].pdl == "PDL-B"
    assert etat.mois.part_incalculable == 0.25


@pytest.mark.parametrize(
    ("kind", "exception"), [("ingestion-lock", IngestionEnCours), ("precondition", PreconditionNonRemplie)]
)
def test_base_indisponible_leve_une_erreur_typee(kind, exception):
    with pytest.raises(exception):
        _client(httpx.Response(503, json={"detail": "…"}, headers={"X-Error-Kind": kind})).etat_enedis(["A"])


def test_garde_de_version():
    with pytest.raises(ContractVersionError):
        _client(httpx.Response(200, json=REPONSE, headers={"X-Contract-Version": "0"})).etat_enedis(["A"])
