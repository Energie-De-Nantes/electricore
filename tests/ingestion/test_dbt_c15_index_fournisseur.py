"""Index du calendrier fournisseur pivotés dans `flux_c15` (#755).

Au niveau d'ouverture 0, le bloc *Classe_Temporelle_Distributeur* est absent : les index
avant/après ne sont portés que par le calendrier fournisseur (*Classe_Temporelle*). Ils
sortent dans leurs propres colonnes `*_index_fournisseur_<cadran>_kwh`, avec leur famille
de cadrans, sans se mêler à ceux du distributeur. Ils n'entrent pas (encore) dans
`releves`. Skip si dbt absent (`uv sync --extra dbt`).
"""

from pathlib import Path

import duckdb
import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

from dbt.cli.main import dbtRunner  # noqa: E402

PROJET_DBT = Path(__file__).parents[2] / "electricore" / "ingestion" / "dbt"


def _classes(index: dict[str, int]) -> list[dict]:
    return [
        {"Id_Classe_Temporelle": c, "Classe_Mesure": "1", "Sens_Mesure": "0", "Unite_Mesure": "kWh", "Valeur": str(v)}
        for c, v in index.items()
    ]


def _releve(code: str, fournisseur: dict[str, int], distributeur: dict[str, int]) -> dict:
    releve = {
        "Code_Qualification": code,
        "Date_Releve": "2025-01-10T00:01:00+01:00",
        "Id_Calendrier": "FC000001",
        "Nature_Index": "REEL",
        "Classe_Temporelle": _classes(fournisseur),
    }
    if distributeur:
        releve["Id_Calendrier_Distributeur"] = "DI000001"
        releve["Classe_Temporelle_Distributeur"] = _classes(distributeur)
    return releve


def _prm(rsc: str, niveau: str, avant: dict[str, int], apres: dict[str, int], distributeur=None) -> dict:
    distributeur = distributeur or {}
    return {
        "Id_PRM": "",  # PDL factice à 14 chiffres posé par la fixture ; la RSC reste la clé lisible
        "Niveau_Ouverture_Services": niveau,
        "Situation_Contractuelle": [{"Ref_Situation_Contractuelle": rsc}],
        "Evenement_Declencheur": [
            {
                "Nature_Evenement": "MCT",
                "Date_Evenement": "2025-01-10T00:01:00+01:00",
                "Releves": [{"Donnees_Releve": [_releve("1", avant, distributeur), _releve("2", apres, distributeur)]}],
            }
        ],
    }


@pytest.fixture(scope="module")
def base(tmp_path_factory) -> Path:
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    prms = [
        _prm("nc-hphc", "0", {"HP": 1000, "HC": 2000}, {"HP": 1010, "HC": 2020}),
        _prm("nc-base", "0", {"BASE": 500}, {"BASE": 510}),
        _prm("nc-4-cadrans", "0", {"HPH": 1, "HCH": 2, "HPB": 3, "HCB": 4}, {"HPH": 1, "HCH": 2, "HPB": 3, "HCB": 4}),
        _prm("nc-semaine-weekend", "0", {"HPSEM": 1, "HCSEM": 2}, {"HPSEM": 1, "HCSEM": 2}),
        _prm("communicant", "2", {"BASE": 9569}, {"BASE": 9570}, distributeur={"BASE": 2531}),
    ]
    for i, prm in enumerate(prms):
        prm["Id_PRM"] = f"9910000000000{i}"
    tmp = tmp_path_factory.mktemp("c15_fournisseur")
    db_path = tmp / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_c15_index_fournisseur",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    document = {"file_name": "c15.xml", "modification_date": "2025-01-11T00:00:00", "content": {"PRM": prms}}
    lander_documents_bruts(pipeline, "raw_c15", [document])
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("DBT_DUCKDB_PATH", str(db_path))
        commande = ["run", "--select", "+int_releves__c15", "--target-path", str(tmp / "target")]
        res = dbtRunner().invoke([*commande, "--project-dir", str(PROJET_DBT), "--profiles-dir", str(PROJET_DBT)])
    assert res.success, res.exception
    return db_path


def _lire(db_path: Path, table: str) -> list[dict]:
    con = duckdb.connect(str(db_path))
    try:
        return con.execute(f"select * from flux_enedis.{table}").pl().to_dicts()
    finally:
        con.close()


@pytest.fixture(scope="module")
def lignes(base) -> dict[str, dict]:
    return {ligne["ref_situation_contractuelle"]: ligne for ligne in _lire(base, "flux_c15")}


def test_non_communicant_garde_ses_index_fournisseur(lignes):
    ligne = lignes["nc-hphc"]
    assert (ligne["avant_index_fournisseur_hp_kwh"], ligne["avant_index_fournisseur_hc_kwh"]) == (1000, 2000)
    assert (ligne["apres_index_fournisseur_hp_kwh"], ligne["apres_index_fournisseur_hc_kwh"]) == (1010, 2020)
    assert ligne["avant_famille_cadrans_fournisseur"] == ligne["apres_famille_cadrans_fournisseur"] == "hp_hc"
    # Rien ne glisse dans les colonnes du distributeur.
    assert ligne["avant_index_hp_kwh"] is None and ligne["apres_index_hc_kwh"] is None


@pytest.mark.parametrize(
    ("rsc", "famille"),
    [("nc-base", "base"), ("nc-hphc", "hp_hc"), ("nc-4-cadrans", "4_cadrans"), ("nc-semaine-weekend", None)],
)
def test_famille_de_cadrans_fournisseur(lignes, rsc, famille):
    assert lignes[rsc]["avant_famille_cadrans_fournisseur"] == famille


def test_classes_hors_cadrans_canoniques_non_pivotees(lignes):
    ligne = lignes["nc-semaine-weekend"]
    assert all(v is None for k, v in ligne.items() if "index_fournisseur" in k)


def test_communicant_les_deux_calendriers_sans_ambiguite(lignes):
    ligne = lignes["communicant"]
    assert ligne["avant_index_base_kwh"] == 2531
    assert ligne["avant_index_fournisseur_base_kwh"] == 9569
    assert ligne["apres_index_fournisseur_base_kwh"] == 9570


def test_index_fournisseur_hors_releves(base):
    """Décision #755 : seul le calendrier distributeur alimente `releves` (cf. docs/ingestion.md)."""
    rscs = {ligne["ref_situation_contractuelle"] for ligne in _lire(base, "int_releves__c15")}
    assert rscs == {"communicant"}
