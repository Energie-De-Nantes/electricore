"""Formule tarifaire fournisseur et code postal extraits du C15 (`flux_c15`, #783, ADR-0059).

La formule se lit sur les classes que portent les relevés du calendrier fournisseur. Ce
qu'Enedis ne donne pas reste vide, et rien d'autre que le code postal ne sort de l'adresse.
Skip si dbt absent (`uv sync --extra dbt`).
"""

from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

PROJET_DBT = Path(__file__).parents[2] / "electricore" / "ingestion" / "dbt"

PERSONNEL = "DONNEE-PERSONNELLE"


def _prm(rsc: str, calendrier: str | None, classes: list[str]) -> dict:
    """PRM C15 synthétique ; `classes` vide = événement sans relevé."""
    releve = {
        "Code_Qualification": "2",
        "Id_Calendrier": calendrier,
        "Classe_Temporelle": [{"Id_Classe_Temporelle": c} for c in classes],
        "Classe_Temporelle_Distributeur": [],
    }
    return {
        "Id_PRM": f"PDL-{rsc}",
        "Adresse_Installation": [{"Rue": PERSONNEL, "Libelle_Commune": PERSONNEL, "Code_Postal": "00000"}],
        "Situation_Contractuelle": [
            {
                "Ref_Situation_Contractuelle": rsc,
                "Structure_Tarifaire": [{"Id_Calendrier": calendrier, "Puissance_Souscrite": "6"}],
                "Titulaire_Contrat": [
                    {
                        "Categorie": "RES",
                        "Personne_Physique": [{"Nom": PERSONNEL, "Prenom": PERSONNEL}],
                        "Coordonnees_Contact": [{"Email": PERSONNEL, "Telephone1_Num": PERSONNEL}],
                        "Adresse_Postale": [{"Ligne_1": PERSONNEL}],
                    }
                ],
            }
        ],
        "Evenement_Declencheur": [
            {
                "Nature_Evenement": "MES",
                "Date_Evenement": "2025-01-10T00:01:00+01:00",
                "Releves": [{"Donnees_Releve": [releve] if classes else []}],
            }
        ],
    }


@pytest.fixture(scope="module")
def lignes(tmp_path_factory) -> dict[str, dict]:
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    prms = [
        _prm("base", "CAL-BASE", ["BASE"]),
        _prm("base-sans-releve", "CAL-BASE", []),
        _prm("hp-hc", "CAL-HPHC", ["HP", "HC"]),
        _prm("semaine-weekend", "CAL-SEMWE", ["HPSEM", "HCSEM", "HPWE", "HCWE"]),
        _prm("autre-structure", "CAL-SAISONS", ["HPH", "HCH", "HPB", "HCB"]),
        _prm("non-communicant", None, ["BASE"]),
        _prm("calendrier-jamais-releve", "CAL-INCONNU", []),
    ]
    tmp = tmp_path_factory.mktemp("c15_etat")
    db_path = tmp / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_c15_etat_enedis",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    document = {"file_name": "c15.xml", "modification_date": "2025-01-11T00:00:00", "content": {"PRM": prms}}
    lander_documents_bruts(pipeline, "raw_c15", [document])
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_DUCKDB_PATH", str(db_path))
        # build (modèles + seed de correspondance des classes, ADR-0061), sans les data tests.
        commande = ["build", "--select", "+flux_c15", "--resource-type", "model", "--resource-type", "seed"]
        commande += ["--target-path", str(tmp / "target")]
        res = dbtRunner().invoke([*commande, "--project-dir", str(PROJET_DBT), "--profiles-dir", str(PROJET_DBT)])
    assert res.success, res.exception
    con = duckdb.connect(str(db_path))
    try:
        df = con.execute("select * from flux_enedis.flux_c15").pl()
    finally:
        con.close()
    return {ligne["ref_situation_contractuelle"]: ligne for ligne in df.to_dicts()}


@pytest.mark.parametrize(
    ("rsc", "option"),
    [
        ("base", "base"),
        ("base-sans-releve", "base"),
        ("hp-hc", "hp_hc"),
        ("semaine-weekend", "hp_hc"),
        ("autre-structure", None),
        ("non-communicant", None),
        ("calendrier-jamais-releve", None),
    ],
)
def test_option_tarifaire_lue_sur_les_classes_du_calendrier(lignes, rsc, option):
    assert lignes[rsc]["formule_tarifaire_fournisseur"] == option


def test_seul_le_code_postal_sort_de_l_adresse(lignes):
    assert len(lignes) == 7
    for ligne in lignes.values():
        assert ligne["code_postal"] == "00000"
        assert PERSONNEL not in str(ligne)
