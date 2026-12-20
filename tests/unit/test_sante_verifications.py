"""Le catalogue des vérifications (#833, ADR-0060) : chacune jouée sur des `Lectures` synthétiques.

Aucun patch : une vérification ne lit rien elle-même, tout ce qu'elle lit lui est fourni.
"""

import datetime as dt
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from electricore.core.builds.contexte_mensuel import ContexteMensuel
from electricore.core.sante import VERIFICATIONS, ExecutionEnEchec, Lectures, Sujet, choisir, jouer, lectures_requises

PARIS = ZoneInfo("Europe/Paris")
NOVEMBRE, DECEMBRE = dt.datetime(2026, 11, 1, tzinfo=PARIS), dt.datetime(2026, 12, 1, tzinfo=PARIS)


def _contexte(*periodes: tuple[str, str, bool, bool]) -> ContexteMensuel:
    """Périodes d'énergie de novembre 2026 : (rsc, statut, manque_debut, manque_fin)."""
    rsc, statut, debut, fin = zip(*periodes, strict=True) if periodes else ((),) * 4
    vide = pl.LazyFrame()
    return ContexteMensuel(
        mois="2026-11-01",
        historique_enrichi=vide,
        abonnements=vide,
        energie=pl.LazyFrame(
            {
                "ref_situation_contractuelle": list(rsc),
                "debut": [NOVEMBRE] * len(rsc),
                "fin": [DECEMBRE] * len(rsc),
                "statut_communication": list(statut),
                "releve_manquant_debut": list(debut),
                "releve_manquant_fin": list(fin),
            },
            schema_overrides={"debut": pl.Datetime("us", "Europe/Paris"), "fin": pl.Datetime("us", "Europe/Paris")},
        ),
        releves_utilises=vide,
        facturation_mensuelle=pl.DataFrame({"debut": [NOVEMBRE]}),
    )


def _verifier(code: str, lectures: Lectures):
    (verification,) = choisir(code=code)
    return verification.verifier(lectures)


# --- borne_manquante ---


def test_borne_manquante_un_signalement_par_contrat_communicant():
    lectures = Lectures(
        contexte=_contexte(
            ("RSC-1", "communicante", True, True),
            ("RSC-2", "communicante", False, False),
            ("RSC-3", "non_communicante", True, True),
        ),
        dernieres_dates={"flux_R64": dt.datetime(2026, 11, 20, 8, tzinfo=PARIS)},
        derniers_releves={"RSC-1": NOVEMBRE},
    )

    (s,) = _verifier("borne_manquante", lectures)

    assert s.sujet == Sujet(type="contrat_mois", ref_situation_contractuelle="RSC-1", mois=dt.date(2026, 11, 1))
    assert s.mesures == {
        "dates_bornes": [dt.date(2026, 11, 1), dt.date(2026, 12, 1)],
        "dernier_releve_contrat": dt.date(2026, 11, 1),
        "dernier_releve_r64_parc": dt.date(2026, 11, 20),
        "dernier_releve_r151_parc": None,
    }


def test_borne_manquante_mois_sain_rien():
    lectures = Lectures(
        contexte=_contexte(("RSC-1", "communicante", False, False)), dernieres_dates={}, derniers_releves={}
    )
    assert _verifier("borne_manquante", lectures) == []


# --- sequence_manquante ---


def test_sequence_manquante_un_signalement_par_flux_qui_liste_ses_trous():
    audit = pl.DataFrame(
        [
            ("X12", "X12|A", "trou", "00409"),
            ("X12", "X12|A", "trou", "00181"),
            ("C15", "C15|B", "queue_inverifiable", "00042"),
        ],
        schema=["flux", "cle_sequence", "type_anomalie", "seq_ou_plage"],
        orient="row",
    )

    (s,) = _verifier("sequence_manquante", Lectures(audit_sequences=audit))

    assert s.sujet == Sujet(type="flux", flux="X12")
    assert s.mesures == {
        "trous": [{"cle_sequence": "X12|A", "sequences": "00181"}, {"cle_sequence": "X12|A", "sequences": "00409"}]
    }


# --- job_ingestion_en_echec ---


def test_job_ingestion_en_echec_un_signalement_par_execution_erreur_tronquee():
    debut = dt.datetime(2026, 12, 3, 5, 30)
    lectures = Lectures(
        executions_en_echec=[
            ExecutionEnEchec(id="job-1", mode="all", date=debut, erreur="début\n" + "x" * 2000 + "\nboom"),
            ExecutionEnEchec(id="job-2", mode="r151", date=debut, erreur=None),
        ]
    )

    s1, s2 = _verifier("job_ingestion_en_echec", lectures)

    assert s1.sujet == Sujet(type="exploitation", designation="job-1")
    assert (s1.mesures["job_id"], s1.mesures["mode"], s1.mesures["date"]) == ("job-1", "all", debut)
    assert s1.mesures["erreur"].endswith("boom") and len(s1.mesures["erreur"]) == 1000
    assert s2.mesures["erreur"] == ""


# --- taux_perime ---


def test_taux_perime_au_jour_de_reference():
    lectures = Lectures(
        jour=dt.date(2026, 12, 20),
        derniers_starts_taux={"TURPE": dt.date(2025, 8, 1), "Accise": dt.date(2026, 8, 1), "CTA": dt.date(2000, 1, 1)},
    )

    (s,) = _verifier("taux_perime", lectures)

    assert s.sujet == Sujet(type="referentiel", designation="TURPE")
    assert s.mesures["attendu_depuis"] == dt.date(2026, 8, 1)
    assert s.mesures["dernier_start"] == dt.date(2025, 8, 1)


# --- Le catalogue : une liste, choisie par sujet et code avant toute lecture ---


def test_une_seule_liste_codes_uniques():
    codes = [v.code for v in VERIFICATIONS]
    assert codes == [
        "borne_manquante",
        "job_ingestion_en_echec",
        "taux_perime",
        "sequence_manquante",
        "classe_sans_cadran",
    ]


@pytest.mark.parametrize(
    ("filtres", "codes"),
    [
        ({}, ["borne_manquante", "job_ingestion_en_echec", "taux_perime", "sequence_manquante", "classe_sans_cadran"]),
        ({"sujet": "flux"}, ["sequence_manquante", "classe_sans_cadran"]),
        ({"sujet": "exploitation"}, ["job_ingestion_en_echec"]),
        ({"code": "taux_perime"}, ["taux_perime"]),
        ({"sujet": "flux", "code": "taux_perime"}, []),
        ({"code": "autre_code"}, []),
    ],
)
def test_choisir_par_sujet_et_code(filtres, codes):
    assert [v.code for v in choisir(**filtres)] == codes


@pytest.mark.parametrize("sujet", ["exploitation", "referentiel", "flux"])
def test_sujets_sans_mois_ne_demandent_pas_le_contexte(sujet):
    assert "contexte" not in lectures_requises(choisir(sujet=sujet))


def test_lectures_requises_union_des_lit():
    assert lectures_requises(choisir(sujet="exploitation")) == {"executions_en_echec"}
    assert lectures_requises(choisir(sujet="contrat_mois")) == {"contexte", "dernieres_dates", "derniers_releves"}
    assert lectures_requises(choisir(sujet="referentiel")) | lectures_requises(choisir(sujet="flux")) == (
        lectures_requises(choisir(code="taux_perime")) | {"audit_sequences", "mesures_sans_cadran"}
    )
    assert lectures_requises(()) == frozenset()


def test_jouer_ne_lit_que_ce_que_les_verifications_choisies_lisent():
    """Les autres lectures restent à `None` : la vérification qui les lirait n'est pas jouée."""
    execution = ExecutionEnEchec(id="job-1", mode="all", date=dt.datetime(2026, 12, 3), erreur="boom")
    signalements = jouer(Lectures(executions_en_echec=[execution]), sujet="exploitation")
    assert [(s.code, s.sujet.designation) for s in signalements] == [("job_ingestion_en_echec", "job-1")]


def test_chaque_lecture_est_un_champ_de_lectures():
    import dataclasses
    import typing

    from electricore.core.sante import Lecture

    assert set(typing.get_args(Lecture)) == {f.name for f in dataclasses.fields(Lectures)}
    assert all(v.lit <= set(typing.get_args(Lecture)) for v in VERIFICATIONS)
