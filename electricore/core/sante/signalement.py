"""Le signalement : un fait rendu par une vérification, sans gravité ni mémoire (ADR-0060)."""

import datetime as dt
from dataclasses import dataclass
from typing import Any, Literal, get_args

# Liste fermée des sujets (glossaire « Santé »).
TypeSujet = Literal["flux", "point", "contrat_mois", "parc", "referentiel", "exploitation"]
SUJETS: tuple[str, ...] = get_args(TypeSujet)


@dataclass(frozen=True, slots=True)
class Sujet:
    """Ce sur quoi porte un signalement : un type de la liste fermée et ce qui le désigne."""

    type: str
    ref_situation_contractuelle: str | None = None
    mois: dt.date | None = None
    pdl: str | None = None
    flux: str | None = None
    designation: str | None = None  # ce qui désigne le sujet hors des champs ci-dessus (job, taxe)

    def __post_init__(self) -> None:
        if self.type not in SUJETS:
            raise ValueError(f"Sujet inconnu : {self.type!r} (attendu : {', '.join(SUJETS)})")


@dataclass(frozen=True, slots=True)
class Signalement:
    """Un code stable, un sujet, les chiffres mesurés. Identité : (code, sujet)."""

    code: str
    sujet: Sujet
    mesures: dict[str, Any]
