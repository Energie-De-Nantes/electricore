"""Garde-fou : le contrat client suit le vocabulaire des cadrans (#837, ADR-0035, ADR-0043).

Les modèles du paquet client gardent des champs explicites (typage statique d'un paquet
public) : ils ne peuvent pas importer `core/models/cadrans.py`. Ce test est leur parité
au seam. Il **découvre** tous les modèles pydantic du client (aucune liste à tenir) et,
pour chaque famille de nommage de champs cadran (`energie_*_kwh`, `index_*_kwh`,
`energie_*_mensuel_kwh`…), exige exactement `CADRANS` ou exactement `CADRANS_PRINCIPAUX`.

Sans lui, un cadran oublié côté client disparaît sans bruit : les modèles ignorent les
champs inconnus (`extra="ignore"`).
"""

import importlib
import inspect
import pkgutil
import re

import electricore_client
from pydantic import BaseModel

from electricore.core.models.cadrans import CADRANS, CADRANS_PRINCIPAUX

_CHAMP_CADRAN = re.compile(rf"^(?P<avant>[a-z]+)_(?P<cadran>{'|'.join(CADRANS)})(?P<apres>(?:_[a-z]+)*_kwh)$")


def _modeles_du_client() -> list[type[BaseModel]]:
    modeles = {}
    for info in pkgutil.walk_packages(electricore_client.__path__, prefix="electricore_client."):
        module = importlib.import_module(info.name)
        for _, classe in inspect.getmembers(module, inspect.isclass):
            if issubclass(classe, BaseModel) and classe.__module__.startswith("electricore_client"):
                modeles[f"{classe.__module__}.{classe.__qualname__}"] = classe
    return list(modeles.values())


def ecarts_cadrans(modele: type[BaseModel]) -> dict[str, set[str]]:
    """Familles de champs cadran d'un modèle qui ne valent ni `CADRANS` ni `CADRANS_PRINCIPAUX`.

    Clé : motif de la famille (ex. `energie_*_kwh`) ; valeur : les cadrans portés.
    """
    familles: dict[str, set[str]] = {}
    for champ in modele.model_fields:
        if m := _CHAMP_CADRAN.match(champ):
            familles.setdefault(f"{m['avant']}_*{m['apres']}", set()).add(m["cadran"])
    return {
        motif: cadrans for motif, cadrans in familles.items() if cadrans not in (set(CADRANS), set(CADRANS_PRINCIPAUX))
    }


def test_la_decouverte_trouve_les_modeles_porteurs_de_cadrans():
    """Garde contre un test vacuement vert : la découverte voit bien les modèles connus."""
    noms = {m.__name__ for m in _modeles_du_client()}

    assert {"PeriodeMeta", "ObjetReleve", "LigneReleve", "LigneTurpeVariable", "EstimationProvision"} <= noms


def test_chaque_famille_de_champs_cadran_vaut_cadrans_ou_cadrans_principaux():
    ecarts = {m.__qualname__: e for m in _modeles_du_client() if (e := ecarts_cadrans(m))}

    assert not ecarts, f"modèles client hors vocabulaire des cadrans (cadrans.py) : {ecarts}"


def test_un_modele_a_qui_il_manque_un_cadran_est_signale():
    """Un nouveau modèle est vérifié sans déclaration : il suffit qu'il porte des champs cadran."""

    class Incomplet(BaseModel):
        energie_base_kwh: float | None = None
        energie_hp_kwh: float | None = None
        energie_hc_kwh: float | None = None

    class SansCadran(BaseModel):
        energie_totale_kwh: float | None = None

    assert ecarts_cadrans(Incomplet) == {"energie_*_kwh": {"base", "hp", "hc"}}
    assert ecarts_cadrans(SansCadran) == {}
