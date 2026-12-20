"""Les vérifications et leur liste unique (ADR-0060, #833).

Une vérification est un enregistrement : son code, le type de sujet sur lequel elle porte,
ce qu'elle lit et une fonction pure qui rend des signalements, aucun quand tout va bien. Ce
qu'elle lit lui est fourni par qui la joue, dans un `Lectures` : aucune lecture ici. En
ajouter une : écrire la fonction, l'inscrire dans `VERIFICATIONS`.
"""

import datetime as dt
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

import polars as pl

from electricore.core.builds.contexte_mensuel import ContexteMensuel
from electricore.core.peremption import avertissements_peremption
from electricore.core.sante.signalement import Signalement, Sujet, TypeSujet

# Ce qu'une vérification peut lire : un champ de `Lectures`.
Lecture = Literal[
    "contexte",
    "dernieres_dates",
    "derniers_releves",
    "audit_sequences",
    "mesures_sans_cadran",
    "executions_en_echec",
    "jour",
    "derniers_starts_taux",
]


@dataclass(frozen=True, slots=True)
class ExecutionEnEchec:
    """Une exécution d'ingestion en échec, telle que le registre des jobs la rend."""

    id: str
    mode: str
    date: dt.datetime
    erreur: str | None


@dataclass(frozen=True, slots=True)
class Lectures:
    """Ce que lisent les vérifications, déjà lu (non paresseux). Seul ce qu'elles déclarent est rempli."""

    contexte: ContexteMensuel | None = None
    dernieres_dates: Mapping[str, dt.datetime] | None = None  # dernière date de relevé par source
    derniers_releves: Mapping[str, dt.datetime] | None = None  # dernier relevé par contrat
    audit_sequences: pl.DataFrame | None = None  # vue `audit_sequences`
    mesures_sans_cadran: pl.DataFrame | None = None  # mart `mesures_par_classe`, sans cadran
    executions_en_echec: list[ExecutionEnEchec] | None = None
    jour: dt.date | None = None  # jour de référence, à Paris
    derniers_starts_taux: Mapping[str, dt.date] | None = None  # dernière entrée en vigueur par taxe


@dataclass(frozen=True, slots=True)
class Verification:
    """Une vérification du catalogue : le code qu'elle rend, le type de sujet sur lequel elle porte,
    ce qu'elle lit (champs de `Lectures`) et la fonction pure qui rend ses signalements."""

    code: str
    sujet: TypeSujet  # un seul type de sujet par vérification
    lit: frozenset[Lecture]
    verifier: Callable[[Lectures], list[Signalement]]


def _jour(instant: dt.datetime | None) -> dt.date | None:
    return instant.date() if instant else None


def borne_manquante(lectures: Lectures) -> list[Signalement]:
    """Contrats communicants dont une borne de facturation du mois n'a pas de relevé apparié.

    Un signalement par contrat, qui liste ses bornes manquantes (une ou deux) et la date de
    son dernier relevé ; les dates par source portent sur tout le parc.
    """
    contexte, dernieres_dates, derniers_releves = lectures.contexte, lectures.dernieres_dates, lectures.derniers_releves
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


def sequence_manquante(lectures: Lectures) -> list[Signalement]:
    """Flux dont une séquence d'archives Enedis a un trou, lu dans la vue `audit_sequences` (#788).

    Un signalement par flux (identité (code, sujet), ADR-0060), qui liste ses trous.
    """
    trous = lectures.audit_sequences.filter(pl.col("type_anomalie") == "trou").sort(
        "flux", "cle_sequence", "seq_ou_plage"
    )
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


def classe_sans_cadran(lectures: Lectures) -> list[Signalement]:
    """Flux dont une classe temporelle distributeur n'a pas de cadran (#814, ADR-0061).

    Lit des lignes du mart `mesures_par_classe`. Sa valeur n'entre dans aucune colonne
    `index_*_kwh` : un signalement par flux, avec par (calendrier, classe) le nombre de
    valeurs et de PDL. Côté fournisseur exclu (liste ouverte par nature) ; une valeur vide
    (relevé aux index vides, autre cause) n'est pas comptée.
    """
    sans_cadran = (
        lectures.mesures_sans_cadran.filter(
            (pl.col("cote") == "distributeur") & pl.col("cadran").is_null() & pl.col("valeur").is_not_null()
        )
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


def job_ingestion_en_echec(lectures: Lectures) -> list[Signalement]:
    """Un signalement par exécution d'ingestion en échec (registre en mémoire : perdu au redémarrage)."""
    return [
        Signalement(
            code="job_ingestion_en_echec",
            sujet=Sujet(type="exploitation", designation=e.id),
            mesures={"job_id": e.id, "mode": e.mode, "date": e.date, "erreur": (e.erreur or "")[-1000:]},
        )
        for e in lectures.executions_en_echec
    ]


def taux_perime(lectures: Lectures) -> list[Signalement]:
    """Un signalement par taux régulé présumé périmé au jour de référence (celle de `GET /taxes/peremption`)."""
    return [
        Signalement(
            code="taux_perime",
            sujet=Sujet(type="referentiel", designation=a.taxe),
            mesures={
                "taxe": a.taxe,
                "attendu_depuis": a.attendu_depuis,
                "dernier_start": a.dernier_start,
                "consigne": a.consigne,
            },
        )
        for a in avertissements_peremption(lectures.jour, lectures.derniers_starts_taux)
    ]


# L'ordre de la liste est celui des signalements rendus.
VERIFICATIONS: tuple[Verification, ...] = (
    Verification(
        "borne_manquante",
        "contrat_mois",
        frozenset({"contexte", "dernieres_dates", "derniers_releves"}),
        borne_manquante,
    ),
    Verification("job_ingestion_en_echec", "exploitation", frozenset({"executions_en_echec"}), job_ingestion_en_echec),
    Verification("taux_perime", "referentiel", frozenset({"jour", "derniers_starts_taux"}), taux_perime),
    Verification("sequence_manquante", "flux", frozenset({"audit_sequences"}), sequence_manquante),
    Verification("classe_sans_cadran", "flux", frozenset({"mesures_sans_cadran"}), classe_sans_cadran),
)


def choisir(sujet: TypeSujet | None = None, code: str | None = None) -> tuple[Verification, ...]:
    """Les vérifications du catalogue qui portent sur ce type de sujet et rendent ce code."""
    return tuple(v for v in VERIFICATIONS if sujet in (None, v.sujet) and code in (None, v.code))


def lectures_requises(verifications: Iterable[Verification]) -> frozenset[Lecture]:
    """Ce qu'il faut lire pour jouer ces vérifications : l'union de leurs `lit`."""
    return frozenset().union(*(v.lit for v in verifications))


def jouer(lectures: Lectures, sujet: TypeSujet | None = None, code: str | None = None) -> list[Signalement]:
    """Joue le catalogue, filtré par type de sujet et par code, sur des lectures déjà faites."""
    return [s for v in choisir(sujet, code) for s in v.verifier(lectures)]
