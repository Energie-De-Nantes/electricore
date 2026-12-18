"""État Enedis des contrats, dérivé du flux C15 (#783, ADR-0059).

Enedis est la vérité terrain : on rend ce qu'il dit, sans rien comparer ni compléter. Une
valeur que le dernier événement ne porte pas est rendue vide, jamais reconduite.

Grain : le **jour civil** (ADR-0042). Enedis date un changement du 1er à 00:01, après la
borne de minuit d'une méta-période : comparer des instants le rangerait dans le mauvais mois.
"""

from datetime import date

import polars as pl

from electricore.core.pipelines.energie import _expr_niveau_communicant
from electricore.core.pipelines.perimetre import _SORTIES_C15, presence_perimetre

# Miroir de `ENTREES_C15` du registre loader (un pipeline n'importe pas les loaders, ADR-0019).
_ENTREES_C15 = ("PMES", "MES", "CFNE")

_RSC = "ref_situation_contractuelle"


def _par_jour(c15: pl.DataFrame, colonne: str) -> pl.DataFrame:
    """`colonne` en fin de journée, une ligne par RSC et par jour à événement."""
    return (
        c15.filter(pl.col(_RSC).is_not_null())
        .sort("date_evenement")
        .group_by(_RSC, pl.col("date_evenement").dt.date().alias("jour"))
        .agg(pl.col(colonne).last())
        .sort(_RSC, "jour")
    )


def _changements(c15: pl.DataFrame, colonne: str) -> pl.DataFrame:
    """Jours où `colonne` passe d'une valeur connue à une autre — une apparition n'en est pas un."""
    return (
        _par_jour(c15, colonne)
        .filter(pl.col(colonne).is_not_null())
        .filter(pl.col(colonne) != pl.col(colonne).shift(1).over(_RSC))
    )


def _dernier_changement(c15: pl.DataFrame, colonne: str, alias: str) -> pl.DataFrame:
    return _changements(c15, colonne).group_by(_RSC).agg(pl.col("jour").max().alias(alias))


def _situations(c15: pl.DataFrame) -> pl.DataFrame:
    """Dernière situation connue de chaque RSC, avec son entrée et sa sortie."""
    entree = pl.col("evenement_declencheur").is_in(_ENTREES_C15)
    sortie = pl.col("evenement_declencheur").is_in(_SORTIES_C15)
    return (
        c15.filter(pl.col(_RSC).is_not_null())
        .sort("date_evenement")
        .group_by(_RSC)
        .agg(
            pl.col(
                "pdl",
                "puissance_souscrite_kva",
                "formule_tarifaire_fournisseur",
                "segment_clientele",
                "type_compteur",
                "num_compteur",
                "code_postal",
            ).last(),
            pl.when(pl.col("niveau_ouverture_services").is_not_null())
            .then(
                pl.when(_expr_niveau_communicant("niveau_ouverture_services"))
                .then(pl.lit("communicante"))
                .otherwise(pl.lit("non_communicante"))
            )
            .last()
            .alias("statut_communication"),
            # Premier événement reçu ≠ entrée quand celle-ci précède nos données : date vide.
            pl.col("date_evenement").filter(entree).first().dt.date().alias("date_entree"),
            pl.col("evenement_declencheur").filter(entree).first().alias("evenement_entree"),
            pl.col("ref_demandeur").filter(entree).first(),
            pl.col("date_evenement").filter(sortie).first().dt.date().alias("date_sortie"),
            pl.col("evenement_declencheur").filter(sortie).first().alias("evenement_sortie"),
        )
    )


def etat_contrats(c15: pl.DataFrame, rsc: list[str]) -> pl.DataFrame:
    """État Enedis courant des `rsc` demandées : une ligne par RSC, dans l'ordre reçu.

    Une RSC inconnue d'Enedis ressort avec `connue = False` et le reste vide.
    """
    demandees = pl.DataFrame({_RSC: rsc}, schema={_RSC: pl.Utf8}).unique(maintain_order=True)
    return (
        demandees.join(_situations(c15), on=_RSC, how="left", maintain_order="left")
        .join(_dernier_changement(c15, "puissance_souscrite_kva", "date_changement_puissance"), on=_RSC, how="left")
        .join(
            _dernier_changement(c15, "formule_tarifaire_fournisseur", "date_changement_formule_fournisseur"),
            on=_RSC,
            how="left",
        )
        .select(
            _RSC,
            pl.col("pdl").is_not_null().alias("connue"),
            "pdl",
            "puissance_souscrite_kva",
            "date_changement_puissance",
            "formule_tarifaire_fournisseur",
            "date_changement_formule_fournisseur",
            "date_entree",
            "date_sortie",
            "evenement_sortie",
            "segment_clientele",
            "type_compteur",
            "num_compteur",
            "statut_communication",
        )
    )


def points_sans_contrat(c15: pl.DataFrame, rsc: list[str], a_date: date) -> pl.DataFrame:
    """RSC en service au jour `a_date` et absentes de `rsc`, champs bruts pour trier.

    Simple différence de listes : rien ne dit si c'est un oubli ou le point d'une autre
    entité du périmètre. `a_date` est injectée au boundary (cf. `pdls_actifs_a`).
    """
    en_service = presence_perimetre(c15).filter(
        (pl.col("debut") <= a_date) & (pl.col("fin").is_null() | (pl.col("fin") > a_date))
    )
    return (
        _situations(c15)
        .join(en_service, on=_RSC, how="semi")
        .filter(~pl.col(_RSC).is_in(rsc))
        .sort(_RSC)
        .select(_RSC, "pdl", "date_entree", "evenement_entree", "ref_demandeur", "code_postal")
    )


def ajouter_formule_du_mois(periodes: pl.LazyFrame, c15: pl.DataFrame) -> pl.LazyFrame:
    """Ajoute à chaque méta-période la formule de son **premier jour** (le 1er, ou l'entrée).

    Si la formule change ensuite avant la fin de la période, `date_changement_formule_fournisseur` et
    `nouvelle_formule_tarifaire_fournisseur` portent le dernier changement, celui qui vaut pour la suite.

    Args:
        periodes: méta-périodes (`ref_situation_contractuelle`, `debut`, `fin`).
        c15: événements `flux_c15` avec `formule_tarifaire_fournisseur`.
    """
    bornes = periodes.select(_RSC, "debut", "fin").unique()
    premier_jour, fin = pl.col("debut").dt.date(), pl.col("fin").dt.date()
    au_debut = (
        bornes.join(_par_jour(c15, "formule_tarifaire_fournisseur").lazy(), on=_RSC)
        .filter(pl.col("jour") <= premier_jour)
        .group_by(_RSC, "debut")
        .agg(pl.col("formule_tarifaire_fournisseur").sort_by("jour").last())
    )
    ensuite = (
        bornes.join(_changements(c15, "formule_tarifaire_fournisseur").lazy(), on=_RSC)
        .filter((pl.col("jour") > premier_jour) & (pl.col("jour") < fin))
        .group_by(_RSC, "debut")
        .agg(
            pl.col("jour").max().alias("date_changement_formule_fournisseur"),
            pl.col("formule_tarifaire_fournisseur")
            .sort_by("jour")
            .last()
            .alias("nouvelle_formule_tarifaire_fournisseur"),
        )
    )
    cles = [_RSC, "debut"]
    return periodes.join(au_debut, on=cles, how="left").join(ensuite, on=cles, how="left")
