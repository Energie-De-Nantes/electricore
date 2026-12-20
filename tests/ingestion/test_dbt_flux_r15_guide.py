"""`flux_r15` fidèle au guide Enedis GUI.0292 v3.0.4 (#753).

Deux fichiers R15 schéma-valides (XSD 0293 v2.3.2) landés successivement, comme en
production :

- `r15_releves_initiaux.xml` — un Linky HP/HC (niveau 2, calendriers distributeur
  DI000002 et fournisseur FC000099, grilles d'index différentes) et un compteur
  électromécanique non communicant (niveau 0 : pas de bloc
  Classe_Temporelle_Distributeur, seule la grille fournisseur porte les index) ;
- `r15_annulation_rectification.xml` — rectification d'index du Linky : réémission du
  relevé initial en ANNULE (même Id_Releve) + relevé RECTIFICATIF (nouvel Id_Releve) ;
  plus une rectification SANS index (forfait de consommation, Nature_Index absent).

Skip si dbt n'est pas installé (`uv sync --extra dbt`).
"""

import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"

LINKY = "99100000007531"
NON_COMMUNICANT = "99100000007532"
FORFAIT = "99100000007533"


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    import dlt

    from electricore.ingestion.parsing.xml import xml_vers_dict
    from electricore.ingestion.raw_landing import lander_documents_bruts

    dossier = tmp_path_factory.mktemp("r15_guide")
    db_path = dossier / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_r15_guide",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    for fixture, modification in [
        ("r15_releves_initiaux.xml", "2025-03-04T05:00:00"),
        ("r15_annulation_rectification.xml", "2025-05-04T05:00:00"),
    ]:
        document = xml_vers_dict((FIXTURES / fixture).read_bytes())
        lander_documents_bruts(
            pipeline, "raw_r15", [{"file_name": fixture, "modification_date": modification, "content": document}]
        )
    # dbt en sous-processus : le loader peut ensuite ouvrir la base en read_only.
    resultat = subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            "build",
            "--select",
            "+flux_r15",
            "--project-dir",
            str(PROJET_DBT),
            "--profiles-dir",
            str(PROJET_DBT),
            "--target-path",
            str(dossier / "target"),
        ],
        env={**os.environ, "DBT_DUCKDB_PATH": str(db_path)},
        capture_output=True,
        text=True,
    )
    assert resultat.returncode == 0, f"dbt build a échoué :\n{resultat.stdout}\n{resultat.stderr}"
    return db_path


def _lignes(db_path, pdl):
    con = duckdb.connect(str(db_path), read_only=True)
    cur = con.execute("select * from flux_enedis.flux_r15 where pdl = ? order by id_releve", [pdl])
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes


def test_les_deux_calendriers_sont_ranges_a_leur_place(base):
    """Écart 1 : Id_Calendrier est le calendrier FOURNISSEUR ; le calendrier
    distributeur est Id_Calendrier_Distributeur (guide §4.2.3)."""
    (ligne,) = _lignes(base, LINKY)
    assert ligne["id_calendrier_distributeur"] == "DI000002"
    assert ligne["id_calendrier_fournisseur"] == "FC000099"


def test_la_grille_distributeur_prime_sur_la_grille_fournisseur(base):
    """Linky ouvert aux services : les index viennent de la grille distributeur
    (base de facturation Enedis), pas de la grille fournisseur (valeurs +7)."""
    (ligne,) = _lignes(base, LINKY)
    assert (ligne["index_hp_kwh"], ligne["index_hc_kwh"]) == (11900, 7950)


def test_non_communicant_index_lus_sur_la_grille_fournisseur(base):
    """Écart 2 : niveau d'ouverture 0 → pas de Classe_Temporelle_Distributeur ; les
    index du compteur sont portés par la grille fournisseur (Classe_Temporelle)."""
    (ligne,) = _lignes(base, NON_COMMUNICANT)
    assert ligne["id_calendrier_distributeur"] is None
    assert (ligne["index_hp_kwh"], ligne["index_hc_kwh"]) == (45000, 30000)
    assert ligne["index_base_kwh"] is None


def test_releve_annule_ecarte_et_rectificatif_garde(base):
    """Écart 3 : le relevé réémis en ANNULE et le relevé initial qu'il annule (même
    Id_Releve) disparaissent ; seul le RECTIFICATIF reste, sans collision de clé."""
    lignes = _lignes(base, LINKY)
    assert [(ligne["id_releve"], ligne["statut_releve"]) for ligne in lignes] == [("1000000000000002", "RECTIFICATIF")]


def test_rectification_sans_index_conservee(base):
    """Rectification au forfait (consommation seule, Nature_Index absent) : le relevé
    reste visible (événement), sans index."""
    (ligne,) = _lignes(base, FORFAIT)
    assert ligne["statut_releve"] == "RECTIFICATIF"
    assert ligne["id_calendrier_distributeur"] == "DI000003"
    assert all(ligne[c] is None for c in ligne if c.startswith("index_"))


def test_releve_id_unique(base):
    con = duckdb.connect(str(base), read_only=True)
    (doublons,) = con.execute(
        "select count(*) from (select releve_id from flux_enedis.flux_r15 group by 1 having count(*) > 1)"
    ).fetchone()
    con.close()
    assert doublons == 0


def test_loader_r15_valide_la_base(base):
    """Aval : le loader `r15()` (validateur RelevéIndex, contrôle de présence des
    index par calendrier distributeur) charge toutes les lignes sans SchemaError —
    y compris la rectification sans index, désormais rangée en DI000003."""
    from electricore.core.loaders import r15

    df = r15(database_path=base).collect()
    assert sorted(df["pdl"].to_list()) == [LINKY, NON_COMMUNICANT, FORFAIT]
