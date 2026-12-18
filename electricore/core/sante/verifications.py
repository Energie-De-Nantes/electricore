"""Les vérifications de donnée et leur liste (ADR-0060).

Une vérification est une fonction pure : elle reçoit ce que le service a lu et rend des
signalements, aucun quand tout va bien. `VERIFICATIONS` liste celles qui prennent le contexte
du mois et la dernière date de relevé par source ; en ajouter une : écrire la fonction,
l'inscrire dans `VERIFICATIONS`. `sequence_manquante` n'y est pas : elle lit la vue d'audit
des séquences, pas le mois, et le service l'appelle directement.
"""

import datetime as dt
from collections.abc import Callable

import polars as pl

from electricore.core.builds.contexte_mensuel import ContexteMensuel
from electricore.core.sante.signalement import Signalement, Sujet

Verification = Callable[[ContexteMensuel, dict[str, dt.datetime]], list[Signalement]]


def _jour(instant: dt.datetime | None) -> dt.date | None:
    return instant.date() if instant else None


def borne_manquante(contexte: ContexteMensuel, dernieres_dates: dict[str, dt.datetime]) -> list[Signalement]:
    """Contrats communicants dont une borne de facturation du mois n'a pas de relevé apparié.

    Un signalement par contrat ; si les deux bornes manquent, `date_borne` est la première.
    """
    mois = dt.date.fromisoformat(contexte.mois)
    mois_suivant = (mois + dt.timedelta(days=32)).replace(day=1)
    debut, fin = pl.col("debut").dt.date(), pl.col("fin").dt.date()
    bornes = (
        contexte.energie.filter(pl.col("statut_communication") == "communicante")
        .select(
            "ref_situation_contractuelle",
            pl.when((debut == mois) & pl.col("releve_manquant_debut"))
            .then(debut)
            .when((fin == mois_suivant) & pl.col("releve_manquant_fin"))
            .then(fin)
            .alias("date_borne"),
        )
        .drop_nulls("date_borne")
        .group_by("ref_situation_contractuelle")
        .agg(pl.col("date_borne").min())
        .sort("ref_situation_contractuelle")
        .collect()
    )
    recus = {
        "dernier_releve_r64": _jour(dernieres_dates.get("flux_R64")),
        "dernier_releve_r151": _jour(dernieres_dates.get("flux_R151")),
    }
    return [
        Signalement(
            code="borne_manquante",
            sujet=Sujet(type="contrat_mois", ref_situation_contractuelle=rsc, mois=mois),
            mesures={"date_borne": date_borne, **recus},
        )
        for rsc, date_borne in bornes.iter_rows()
    ]


def sequence_manquante(audit: pl.DataFrame) -> list[Signalement]:
    """Flux dont une séquence d'archives Enedis a un trou, lu dans la vue `audit_sequences` (#788).

    Un signalement par flux (identité (code, sujet), ADR-0060), qui liste ses trous. Ne
    dépend pas du mois : hors `VERIFICATIONS`, qui prennent le contexte mensuel.
    """
    trous = audit.filter(pl.col("type_anomalie") == "trou").sort("flux", "cle_sequence", "seq_ou_plage")
    return [
        Signalement(
            code="sequence_manquante",
            sujet=Sujet(type="flux", flux=flux),
            mesures={
                "trous": [
                    {"cle_sequence": cle, "sequences": seq}
                    for cle, seq in lignes.select("cle_sequence", "seq_ou_plage").iter_rows()
                ]
            },
        )
        for (flux,), lignes in trous.group_by("flux", maintain_order=True)
    ]


VERIFICATIONS: tuple[Verification, ...] = (borne_manquante,)
