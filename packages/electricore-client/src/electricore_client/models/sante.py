"""Modèles de contrat de la santé (`GET /sante`, #786, ADR-0060).

Un *signalement* est un fait : un code stable, un sujet, les chiffres mesurés. Il ne porte
aucune gravité, le lecteur trie ; un code qu'il ne connaît pas reste un fait à montrer.
Son identité est le couple (code, sujet).

Single-sourcés ici (ADR-0043) : le router FastAPI les importe, ne les redéfinit pas.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

# Version du contrat. Source unique.
CONTRAT_VERSION_SANTE = 1

# Liste fermée des sujets.
TypeSujet = Literal["flux", "point", "contrat_mois", "parc", "referentiel", "exploitation"]


class Sujet(BaseModel):
    """Ce sur quoi porte le signalement ; seuls les champs qui désignent ce type sont remplis."""

    model_config = ConfigDict(extra="ignore")

    type: TypeSujet
    ref_situation_contractuelle: str | None = None
    mois: date | None = None
    pdl: str | None = None
    flux: str | None = None
    designation: str | None = None  # ce qui désigne le sujet hors des champs ci-dessus (job, taxe)


class Signalement(BaseModel):
    """Fait rendu par une vérification. `mesures` : chiffres mesurés, propres à chaque code."""

    model_config = ConfigDict(extra="ignore")

    code: str
    sujet: Sujet
    mesures: dict[str, Any] = {}


class Sante(BaseModel):
    """Réponse de `GET /sante`. `signalements` vide : rien à signaler pour `mois`.

    `mois` vaut `None` quand le filtre `sujet` ne demandait que des sujets hors mois
    (`exploitation`, `referentiel`, `flux`) : aucun mois n'a été calculé.
    """

    model_config = ConfigDict(extra="ignore")

    contract_version: int
    mois: date | None
    signalements: list[Signalement]
