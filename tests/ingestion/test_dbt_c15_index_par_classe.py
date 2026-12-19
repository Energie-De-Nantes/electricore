"""Couche longue C15 et mart `mesures_par_classe` (ADR-0061, #817, reprise de #755).

Harnais in-process : lande une fixture C15 schéma-valide (XSD C15 v5.2.0) DEUX fois — la
seconde publication est un *renvoi* (glossaire ingestion, #740) qui porte la situation au
moment de l'extraction (« RESILIE ») —, avec la fixture R151 que le mart réunit aussi,
lance `dbt build` du mart (sans `+`, comme le runner) et de `+flux_c15`, lit le mart et le large.

Situations de la fixture `c15_niveau_0.xml` :
- PRM …817 : niveau d'ouverture 0, grille fournisseur seule (FC099817, HPSEM / HCSEM),
  index avant ET après (MCT) — aucun index distributeur ;
- PRM …818 : niveau 2, MES, index après sur les deux grilles (DI000001 et FC099818, BASE) ;
  le harnais lui ajoute un second événement au même instant (MCT, même RSC) : deux
  occurrences distinctes qui partagent l'identité de relevé (collision, ADR-0028).

Skip si dbt absent (`uv sync --extra dbt`).
"""

import copy
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

from electricore.ingestion.parsing.xml import xml_vers_dict  # noqa: E402

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"

NIVEAU_0 = "99000000000817"
NIVEAU_2 = "99000000000818"


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    """Rend (lignes C15 du mart, lignes de flux_c15 par PDL, statuts des tests dbt)."""
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    tmp = tmp_path_factory.mktemp("c15_long")
    db_path = tmp / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_c15_index_par_classe",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    premiere = xml_vers_dict((FIXTURES / "c15_niveau_0.xml").read_bytes())
    # Collision : un second événement du PRM …818 au même instant (autre nature, même RSC),
    # que la première publication ne départage pas (clé de partition différente).
    collision = copy.deepcopy(next(p for p in premiere["PRM"] if p["Id_PRM"] == NIVEAU_2))
    collision["Evenement_Declencheur"][0]["Nature_Evenement"] = "MCT"
    premiere["PRM"].append(collision)
    renvoi = xml_vers_dict((FIXTURES / "c15_niveau_0.xml").read_bytes())
    for prm in renvoi["PRM"]:
        prm["Situation_Contractuelle"][0]["Etat_Contractuel"] = "RESILIE"
    lander_documents_bruts(
        pipeline,
        "raw_c15",
        [
            {"file_name": "c15_premiere.xml", "modification_date": "2026-11-21T00:00:00", "content": premiere},
            # Nom qui trie AVANT : seule la date de publication doit départager.
            {"file_name": "c15_a_renvoi.xml", "modification_date": "2026-12-05T00:00:00", "content": renvoi},
        ],
    )
    lander_documents_bruts(
        pipeline,
        "raw_r151",
        [
            {
                "file_name": "r151.xml",
                "modification_date": "2026-12-02T00:00:00",
                "content": xml_vers_dict((FIXTURES / "r151_classe_inconnue.xml").read_bytes()),
            }
        ],
    )
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_DUCKDB_PATH", str(db_path))
        resultat = dbtRunner().invoke(
            [
                "build",
                "--select",
                # Sans raw_r64 ni raw_r15 (optionnels) : le mart SANS `+`, comme le runner.
                "+int_c15__index_par_classe",
                "+int_r151__index_par_classe",
                "mesures_par_classe",
                "+flux_c15",
                "--exclude",
                "tag:garde_donnees_reelles",
                "--project-dir",
                str(PROJET_DBT),
                "--profiles-dir",
                str(PROJET_DBT),
                "--target-path",
                str(tmp / "target"),
            ]
        )
    assert resultat.success, f"dbt build a échoué : {resultat.exception}"
    statuts = {r.node.name: str(r.status) for r in resultat.result.results}

    con = duckdb.connect(str(db_path))
    # Instants TIMESTAMPTZ lus en heure de Paris, quel que soit le fuseau de la machine (CI en UTC).
    con.execute("SET TimeZone='Europe/Paris'")
    try:
        mart = con.execute("select * from flux_enedis.mesures_par_classe where flux = 'C15'").pl().to_dicts()
        large = con.execute("select * from flux_enedis.flux_c15").pl().to_dicts()
    finally:
        con.close()
    return mart, {ligne["pdl"]: ligne for ligne in large}, statuts, len(large)


def test_niveau_0_ses_index_fournisseur_avant_apres_sont_dans_le_mart(base):
    """Reprise de #755 : les index du calendrier fournisseur d'un point au niveau 0 (aucune
    grille distributeur) ressortent dans le mart, avant et après, sans cadran (HPSEM/HCSEM)."""
    mart, *_ = base
    obtenu = {
        (x["date_releve"].isoformat(), x["cote"], x["id_calendrier"], x["classe_temporelle"], x["cadran"], x["valeur"])
        for x in mart
        if x["pdl"] == NIVEAU_0
    }

    assert obtenu == {
        ("2026-11-15T00:01:00+01:00", "fournisseur", "FC099817", "HPSEM", None, 4210),
        ("2026-11-15T00:01:00+01:00", "fournisseur", "FC099817", "HCSEM", None, 3120),
        ("2026-11-15T00:02:00+01:00", "fournisseur", "FC099817", "HPSEM", None, 4210),
        ("2026-11-15T00:02:00+01:00", "fournisseur", "FC099817", "HCSEM", None, 3120),
    }
    assert {(x["grandeur"], x["unite"]) for x in mart} == {("index", "kWh")}


def test_avant_et_apres_sont_deux_mesures_distinctes(base):
    """Identité de relevé ADR-0028 (comme `int_releves__c15`) : avant et après ont chacun leur
    `mesure_id`, chacun porté par ses deux classes."""
    mart, *_ = base
    par_mesure = {}
    for x in mart:
        if x["pdl"] == NIVEAU_0:
            par_mesure.setdefault(x["mesure_id"], set()).add(x["classe_temporelle"])

    assert list(par_mesure.values()) == [{"HPSEM", "HCSEM"}] * 2


def test_deux_grilles_d_un_meme_releve_et_parite_avec_le_large(base):
    mart, large, *_ = base
    obtenu = {
        (x["cote"], x["id_calendrier"], x["classe_temporelle"], x["cadran"], x["valeur"])
        for x in mart
        if x["pdl"] == NIVEAU_2
    }

    assert obtenu == {
        ("distributeur", "DI000001", "BASE", "base", 15230),
        ("fournisseur", "FC099818", "BASE", "base", 15230),
    }
    # Le large est le pivot du côté distributeur de la couche longue.
    assert large[NIVEAU_2]["apres_index_base_kwh"] == 15230
    assert large[NIVEAU_2]["apres_id_calendrier_distributeur"] == "DI000001"
    assert large[NIVEAU_2]["apres_id_calendrier_fournisseur"] == "FC099818"


def test_niveau_0_reste_sans_index_ni_calendrier_dans_le_large(base):
    """Pas de colonnes larges fournisseur (#802 fermée) : le large du point au niveau 0 garde
    sa forme, index et métadonnées de relevé vides (aucune classe distributeur)."""
    _, large, *_ = base
    ligne = large[NIVEAU_0]

    assert all(v is None for k, v in ligne.items() if k.endswith("_kwh"))
    assert ligne["avant_id_calendrier_fournisseur"] is None
    assert ligne["apres_date_releve"] is None


def test_renvoi_dedoublonne_comme_dans_le_large_premiere_publication(base):
    """Le renvoi (publié plus tard, « RESILIE ») est écarté dans le long comme dans le large :
    la première publication fait foi (#740), quel que soit l'ordre des noms de fichier."""
    mart, large, statuts, _ = base

    assert {x["occurrence_id"].split("#")[0] for x in mart} == {"c15_premiere.xml"}
    assert len(mart) == 6
    assert {ligne["etat_contractuel"] for ligne in large.values()} == {"EN SERVICE"}
    assert statuts["assert_mesures_par_classe_cle_unique"] == "pass"


def test_collision_meme_instant_une_seule_occurrence_par_mesure(base):
    """Deux événements distincts du même PDL au même instant (MES + MCT) partagent le
    `releve_id` : le large garde les deux, le mart une seule occurrence par mesure (sinon la
    clé `mesures_par_classe` serait dupliquée)."""
    mart, _, statuts, nb_large = base
    occurrences = {}
    for x in mart:
        occurrences.setdefault(x["mesure_id"], set()).add(x["occurrence_id"])

    assert nb_large == 3
    assert all(len(o) == 1 for o in occurrences.values())
    assert statuts["assert_mesures_par_classe_cle_unique"] == "pass"
