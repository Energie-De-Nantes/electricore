"""Cockpit des affaires SGE ouvertes (`GET /perimetre/affaires`, #276, #641).

Logique métier de l'endpoint — exclusion AME par défaut, filtre `origine`, tri par
ancienneté — sortie du router pour qu'il ne fasse que du transport. Pur : les jalons et
l'instant de référence sont injectés par le router (IO et horloge au boundary).
"""

from datetime import datetime

import polars as pl

from electricore.api.models import AffaireOuverte
from electricore.core.pipelines.affaires import affaires_ouvertes


def lister_affaires_ouvertes(
    jalons: pl.DataFrame,
    *,
    maintenant: datetime,
    origine: str | None = None,
    inclure_ame: bool = False,
) -> list[AffaireOuverte]:
    """Affaires non soldées, les plus anciennes d'abord (= les plus actionnables).

    AME (souscription de flux de données ≈ 45 % du volume) est écarté sauf `inclure_ame` ;
    `origine` (`initiee` / `recue`) restreint à X12 ou X13.
    """
    vue = affaires_ouvertes(jalons, maintenant=maintenant, exclure_prestations=() if inclure_ame else ("AME",))
    if origine:
        vue = vue.filter(pl.col("origine") == origine)
    return [AffaireOuverte.model_validate(a) for a in vue.sort("anciennete_jours", descending=True).to_dicts()]
