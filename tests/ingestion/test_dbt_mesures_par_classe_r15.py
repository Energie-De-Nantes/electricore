"""Couche longue R15 dans le mart `mesures_par_classe` (ADR-0061, #816).

Harnais in-process : lande trois fichiers R15 schéma-valides (XSD 0293 v2.3.2) dans
l'ordre de production, plus un R151 (le mart réunit les deux flux), lance
`dbt build --select +mesures_par_classe` et lit le mart.

- `r15_releves_initiaux.xml` / `r15_annulation_rectification.xml` (#753) : un Linky
  DI000002 dont le relevé initial est ANNULE puis RECTIFICATIF, un compteur non
  communicant (niveau 0, grille fournisseur seule), une rectification au forfait (sans
  index : Classe_Mesure 2 seulement) ;
- `r15_classe_inconnue.xml` : PRM …8161 en calendrier distributeur `DN999999` dont la
  seule classe est `THN` (forme relevée par le spike #811), BASE côté fournisseur ;
  PRM …8162 non communicant (niveau 0, pas de grille distributeur). Ce fichier est landé
  une 2ᵉ fois sous un nom plus récent (`RELIVRAISON`) : re-livraison dédoublonnée par le mart.

Skip si dbt absent (`uv sync --extra dbt`).
"""

import os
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

TEST_WARN = "assert_mesures_par_classe_sans_cadran_distributeur"
# Même contenu que r15_classe_inconnue.xml, nom plus récent (occurrence_id plus grand).
RELIVRAISON = "r15_classe_inconnue_relivraison.xml"


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    dossier = tmp_path_factory.mktemp("mesures_r15")
    db_path = dossier / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_mesures_par_classe_r15",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    for fixture, nom, modification in [
        ("r15_releves_initiaux.xml", "r15_releves_initiaux.xml", "2025-03-04T05:00:00"),
        ("r15_annulation_rectification.xml", "r15_annulation_rectification.xml", "2025-05-04T05:00:00"),
        ("r15_classe_inconnue.xml", "r15_classe_inconnue.xml", "2025-06-04T05:00:00"),
        ("r15_classe_inconnue.xml", RELIVRAISON, "2025-07-04T05:00:00"),
    ]:
        document = xml_vers_dict((FIXTURES / fixture).read_bytes())
        lander_documents_bruts(
            pipeline, "raw_r15", [{"file_name": nom, "modification_date": modification, "content": document}]
        )
    lander_documents_bruts(
        pipeline,
        "raw_r151",
        [
            {
                "file_name": "r151.xml",
                "modification_date": "2026-01-01T00:00:00",
                "content": xml_vers_dict((FIXTURES / "r151.xml").read_bytes()),
            }
        ],
    )

    ancien = os.environ.get("DBT_DUCKDB_PATH")
    os.environ["DBT_DUCKDB_PATH"] = str(db_path)
    try:
        resultat = dbtRunner().invoke(
            [
                "build",
                "--select",
                # Sans raw_r64 (optionnel) : le mart SANS `+`, comme le runner, ancêtres tirés à part.
                "+int_r15__index_par_classe",
                "+int_r151__index_par_classe",
                "mesures_par_classe",
                "+flux_r15",
                "--store-failures",
                "--project-dir",
                str(PROJET_DBT),
                "--profiles-dir",
                str(PROJET_DBT),
                "--target-path",
                str(dossier / "target"),
            ]
        )
    finally:
        if ancien is None:
            os.environ.pop("DBT_DUCKDB_PATH", None)
        else:
            os.environ["DBT_DUCKDB_PATH"] = ancien
    assert resultat.success, f"dbt build +mesures_par_classe a échoué : {resultat.exception}"
    statuts = {r.node.name: (str(r.status), r.failures) for r in resultat.result.results}
    return db_path, statuts


def _requete(db_path, sql):
    con = duckdb.connect(str(db_path))
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes


def _mart_r15(db_path):
    return _requete(db_path, "select * from flux_enedis.mesures_par_classe where flux = 'R15'")


def test_toutes_les_classes_r15_des_deux_cotes_avec_leur_cadran(base):
    """Chaque classe d'index (Classe_Mesure 1, soutirage) des relevés non annulés est
    gardée, côté distributeur ET fournisseur, avec son calendrier et son cadran éventuel.
    Le relevé ANNULE et l'initial qu'il annule disparaissent ; les consommations
    (Classe_Mesure 2) et la rectification au forfait n'ont pas de ligne."""
    db_path, _ = base
    obtenu = {
        (x["pdl"], x["cote"], x["id_calendrier"], x["classe_temporelle"], x["cadran"], x["valeur"])
        for x in _mart_r15(db_path)
    }

    assert obtenu == {
        # Linky DI000002 : seul le RECTIFICATIF reste (11900/7950, pas 12000/8000).
        ("99100000007531", "distributeur", "DI000002", "HP", "hp", 11900),
        ("99100000007531", "distributeur", "DI000002", "HC", "hc", 7950),
        ("99100000007531", "fournisseur", "FC000099", "HP", "hp", 11907),
        ("99100000007531", "fournisseur", "FC000099", "HC", "hc", 7957),
        # Non communicants (niveau 0) : grille fournisseur seule, sans calendrier.
        ("99100000007532", "fournisseur", None, "HP", "hp", 45000),
        ("99100000007532", "fournisseur", None, "HC", "hc", 30000),
        ("99100000008162", "fournisseur", None, "HP", "hp", 22100),
        ("99100000008162", "fournisseur", None, "HC", "hc", 18300),
        # Classe inconnue : gardée avec sa valeur, sans cadran.
        ("99100000008161", "distributeur", "DN999999", "THN", None, 6150),
        ("99100000008161", "fournisseur", "FC000012", "BASE", "base", 6152),
    }


def test_ligne_r15_porte_grandeur_unite_et_identite(base):
    db_path, _ = base
    (thn,) = [x for x in _mart_r15(db_path) if x["classe_temporelle"] == "THN"]
    (flux,) = _requete(db_path, "select distinct releve_id from flux_enedis.flux_r15 where pdl = '99100000008161'")

    assert (thn["grandeur"], thn["unite"]) == ("index", "kWh")
    assert thn["mesure_id"] == flux["releve_id"]


def test_cle_unique_avec_r15(base):
    db_path, statuts = base
    lignes = _requete(db_path, "select * from flux_enedis.mesures_par_classe")
    cles = [(x["flux"], x["mesure_id"], x["cote"], x["id_calendrier"], x["classe_temporelle"]) for x in lignes]

    assert len(cles) == len(set(cles))
    assert statuts["assert_mesures_par_classe_cle_unique"][0] == "pass"


def test_relivraison_r15_garde_la_seule_occurrence_la_plus_recente(base):
    """Le fichier r15_classe_inconnue.xml landé deux fois : flux_r15 garde les deux
    occurrences, le mart une seule par mesure, celle du fichier le plus récent."""
    db_path, _ = base
    lignes = [x for x in _mart_r15(db_path) if x["pdl"] in ("99100000008161", "99100000008162")]
    (n_flux,) = _requete(
        db_path,
        "select count(*) as n from flux_enedis.flux_r15 where pdl in ('99100000008161', '99100000008162')",
    )

    assert n_flux["n"] == 4
    assert len(lignes) == 4
    assert {x["occurrence_id"].split("#")[0] for x in lignes} == {RELIVRAISON}


def test_warn_compte_thn_cote_distributeur(base):
    """La classe THN (DN999999) côté distributeur est comptée ; le côté fournisseur et
    les relevés sans grille distributeur (niveau 0) ne le sont pas."""
    db_path, _ = base
    warn = _requete(db_path, f"select * from flux_enedis_dbt_test__audit.{TEST_WARN} where flux = 'R15'")

    assert [(x["id_calendrier"], x["classe_temporelle"], x["n_valeurs"], x["n_releves"]) for x in warn] == [
        ("DN999999", "THN", 1, 1)
    ]


def test_flux_r15_pivote_la_couche_longue_avec_repli_fournisseur(base):
    """Le pivot large garde la règle de grille du flux : distributeur d'abord (THN, sans
    cadran → relevé vide, la BASE fournisseur n'est PAS reprise), fournisseur en repli
    quand la grille distributeur manque (niveau 0)."""
    db_path, _ = base
    lignes = {
        x["pdl"]: x
        for x in _requete(
            db_path,
            "select * from flux_enedis.flux_r15 where pdl in ('99100000008161', '99100000008162')",
        )
    }

    assert all(lignes["99100000008161"][c] is None for c in lignes["99100000008161"] if c.startswith("index_"))
    assert (lignes["99100000008162"]["index_hp_kwh"], lignes["99100000008162"]["index_hc_kwh"]) == (22100, 18300)
