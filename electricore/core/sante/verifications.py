"""Les vérifications de donnée et leur liste (ADR-0060).

Une vérification est une fonction pure : elle reçoit ce que le service a lu et rend des
signalements, aucun quand tout va bien. `VERIFICATIONS` liste celles qui prennent le contexte
du mois et la dernière date de relevé par source puis par contrat ; en ajouter une : écrire la fonction,
l'inscrire dans `VERIFICATIONS`. `sequence_manquante` et `classe_sans_cadran` n'y sont pas : elles
lisent la vue d'audit des séquences et le mart des mesures par classe, pas le mois, et le
service les appelle directement.
"""

import datetime as dt
from collections.abc import Callable

import polars as pl

from electricore.core.builds.contexte_mensuel import ContexteMensuel
from electricore.core.sante.signalement import Signalement, Sujet

Verification = Callable[[ContexteMensuel, dict[str, dt.datetime], dict[str, dt.datetime]], list[Signalement]]


def _jour(instant: dt.datetime | None) -> dt.date | None:
    return instant.date() if instant else None


def borne_manquante(
    contexte: ContexteMensuel, dernieres_dates: dict[str, dt.datetime], derniers_releves: dict[str, dt.datetime]
) -> list[Signalement]:
    """Contrats communicants dont une borne de facturation du mois n'a pas de relevé apparié.

    Un signalement par contrat, qui liste ses bornes manquantes (une ou deux) et la date de
    son dernier relevé ; les dates par source portent sur tout le parc.
    """
    mois = dt.date.fromisoformat(contexte.mois)
    mois_suivant = (mois + dt.timedelta(days=32)).replace(day=1)
    rsc, debut, fin = "ref_situation_contractuelle", pl.col("debut").dt.date(), pl.col("fin").dt.date()
    communicants = contexte.energie.filter(pl.col("statut_communication") == "communicante")
    bornes = (
        pl.concat(
            [
                communicants.filter((debut == mois) & pl.col("releve_manquant_debut")).select(rsc, debut.alias("b")),
                communicants.filter((fin == mois_suivant) & pl.col("releve_manquant_fin")).select(rsc, fin.alias("b")),
            ]
        )
        .group_by(rsc)
        .agg(pl.col("b").unique().sort())
        .sort(rsc)
        .collect()
    )
    parc = {
        "dernier_releve_r64_parc": _jour(dernieres_dates.get("flux_R64")),
        "dernier_releve_r151_parc": _jour(dernieres_dates.get("flux_R151")),
    }
    return [
        Signalement(
            code="borne_manquante",
            sujet=Sujet(type="contrat_mois", ref_situation_contractuelle=ref, mois=mois),
            mesures={"dates_bornes": dates, "dernier_releve_contrat": _jour(derniers_releves.get(ref)), **parc},
        )
        for ref, dates in bornes.iter_rows()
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


def classe_sans_cadran(mesures: pl.DataFrame) -> list[Signalement]:
    """Flux dont une classe temporelle distributeur n'a pas de cadran (#814, ADR-0061).

    Lit des lignes du mart `mesures_par_classe`. Sa valeur n'entre dans aucune colonne
    `index_*_kwh` : un signalement par flux, avec par (calendrier, classe) le nombre de
    valeurs et de PDL. Côté fournisseur exclu (liste ouverte par nature) ; une valeur vide
    (relevé aux index vides, autre cause) n'est pas comptée.
    """
    sans_cadran = (
        mesures.filter((pl.col("cote") == "distributeur") & pl.col("cadran").is_null() & pl.col("valeur").is_not_null())
        .group_by("flux", "id_calendrier", "classe_temporelle")
        .agg(n_valeurs=pl.len(), n_pdl=pl.col("pdl").n_unique())
        .sort("flux", "id_calendrier", "classe_temporelle")
    )
    return [
        Signalement(
            code="classe_sans_cadran",
            sujet=Sujet(type="flux", flux=flux),
            mesures={"classes": lignes.drop("flux").to_dicts()},
        )
        for (flux,), lignes in sans_cadran.group_by("flux", maintain_order=True)
    ]


VERIFICATIONS: tuple[Verification, ...] = (borne_manquante,)
