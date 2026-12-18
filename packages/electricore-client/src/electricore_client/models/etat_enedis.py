"""Modèles de contrat de l'état Enedis (POST RPC, #783, ADR-0059).

`POST /perimetre/etat-enedis` : l'appelant envoie ses `ref_situation_contractuelle`,
electricore rend en une fois leur état chez Enedis, les points en service que l'appelant
n'a pas cités, et l'état du dernier mois révolu. Enedis est la vérité terrain : rien n'est
comparé. Une valeur qu'Enedis ne donne pas est `None` — l'appelant garde alors la sienne.

Aucun nom, aucune coordonnée, aucune adresse : seul le code postal de l'installation sort.

Single-sourcés ici (ADR-0043) : le router FastAPI les importe, ne les redéfinit pas.
"""

from __future__ import annotations

from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

# Version du contrat. Source unique.
CONTRAT_VERSION_ETAT_ENEDIS = 1


class EtatEnedisRequest(BaseModel):
    """Toutes les RSC de l'appelant, en un seul lot (plusieurs milliers acceptées)."""

    model_config = ConfigDict(extra="ignore")

    rsc: list[str] = Field(..., description="Situations contractuelles (ref_situation_contractuelle) de l'appelant")


class EtatContrat(BaseModel):
    """Ce qu'Enedis dit d'une RSC. `connue = False` : RSC inconnue, tout le reste est `None`."""

    model_config = ConfigDict(extra="ignore")

    ref_situation_contractuelle: str
    connue: bool
    pdl: str | None = None
    puissance_souscrite_kva: float | None = None
    date_changement_puissance: date | None = Field(None, description="Dernier changement de puissance")
    formule_tarifaire_fournisseur: Literal["base", "hp_hc"] | None = Field(
        None, description="Vide si Enedis ne la donne pas (compteur non communicant)"
    )
    date_changement_formule_fournisseur: date | None = Field(None, description="Dernier changement de formule")
    date_entree: date | None = None
    date_sortie: date | None = Field(
        None, description="Jour civil demi-ouvert (ADR-0042/0052) : absente du périmètre dès ce jour"
    )
    evenement_sortie: str | None = Field(None, description="Code de sortie C15 : RES ou CFNS")
    segment_clientele: str | None = None
    type_compteur: str | None = None
    num_compteur: str | None = None
    statut_communication: Literal["communicante", "non_communicante"] | None = None


class PointSansContrat(BaseModel):
    """RSC en service que l'appelant n'a pas citée, avec des champs bruts pour la trier."""

    model_config = ConfigDict(extra="ignore")

    ref_situation_contractuelle: str
    pdl: str
    date_entree: date | None = None
    evenement_entree: str | None = Field(None, description="Code d'entrée C15 : MES, PMES ou CFNE")
    ref_demandeur: str | None = Field(None, description="Référence demandeur de l'entrée (saisie libre)")
    code_postal: str | None = None


class EtatMois(BaseModel):
    """Le dernier mois révolu est-il facturable, ou manque-t-il des données ?"""

    model_config = ConfigDict(extra="ignore")

    mois: date = Field(..., description="Premier jour du dernier mois révolu")
    nb_communicants: int = Field(..., description="Contrats cités, communicants sur ce mois")
    nb_incalculables: int = Field(..., description="Parmi eux, ceux dont l'énergie est incalculable")
    part_incalculable: float | None = Field(None, description="Rapport des deux, entre 0 et 1 ; vide sans communicant")
    dernier_releve_r151: date | None = None
    dernier_releve_r64: date | None = None


class EtatEnedis(BaseModel):
    """Réponse complète : état des contrats cités, points sans contrat, état du mois."""

    model_config = ConfigDict(extra="ignore")

    contract_version: int
    contrats: list[EtatContrat]
    points_sans_contrat: list[PointSansContrat]
    mois: EtatMois
