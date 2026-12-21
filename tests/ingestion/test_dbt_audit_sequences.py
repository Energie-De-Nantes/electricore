"""Audit de séquences Enedis (#645, PRD #644) : macro `audit_sequences` (brique commune,
regexp de nomenclature + segments + trous + queue + noms non reconnus) et mart
`audit_sequences` (union des tables brutes + contrôle intra-zip rétrospectif).

Harnais in-process (mécanique, fixtures contrôlées) : lande des documents synthétiques
dans les tables `raw_*`, `_source_zip` porté par des noms d'archive couvrant chaque
classe d'anomalie (glossaire, `electricore/ingestion/CONTEXT.md` « Complétude des flux »),
lance `dbt build --select +audit_sequences`, vérifie les lignes de la vue.

Skip si dbt absent (`uv sync --extra dbt`).
"""

import shutil
from pathlib import Path

import pytest

pytest.importorskip("dbt.cli.main", reason="dbt absent — uv sync --extra dbt")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb absent — uv sync --extra dbt")

import duckdb  # noqa: E402
from dbt.cli.main import dbtRunner  # noqa: E402

from electricore.ingestion.parsing.xml import xml_vers_dict  # noqa: E402

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"
FIXTURES = RACINE / "tests" / "fixtures" / "flux"


def _invoke(commande: list[str], db_path: Path, tmp_path: Path):
    import os

    ancien = os.environ.get("DBT_DUCKDB_PATH")
    os.environ["DBT_DUCKDB_PATH"] = str(db_path)
    try:
        return dbtRunner().invoke(
            [
                *commande,
                "--project-dir",
                str(PROJET_DBT),
                "--profiles-dir",
                str(PROJET_DBT),
                "--target-path",
                str(tmp_path / "target"),
            ]
        )
    finally:
        if ancien is None:
            os.environ.pop("DBT_DUCKDB_PATH", None)
        else:
            os.environ["DBT_DUCKDB_PATH"] = ancien


# Contenu XML réutilisé pour toutes les lignes saines par défaut : seul `_source_zip`
# (et `file_name`, pour la distinction de clé primaire dlt) varie d'un scénario à l'autre —
# le CONTENU du document n'a aucune incidence sur l'audit de séquences (qui ne lit que le
# nom de zip). Un seul document par flux est pré-parsé, réutilisé partout.
_CONTENUS = {
    "raw_c15": xml_vers_dict((FIXTURES / "c15_avec_releves.xml").read_bytes()),
    "raw_r15": xml_vers_dict((FIXTURES / "r15.xml").read_bytes()),
    "raw_f12": xml_vers_dict((FIXTURES / "f12.xml").read_bytes()),
    "raw_f15": xml_vers_dict((FIXTURES / "f15.xml").read_bytes()),
    "raw_r151": xml_vers_dict((FIXTURES / "r151.xml").read_bytes()),
    "raw_c12": xml_vers_dict((FIXTURES / "c12_xsd.xml").read_bytes()),
    "raw_affaires": xml_vers_dict((FIXTURES / "affaires_X12.xml").read_bytes()),
    # R17 : table brute OPTIONNELLE (un fournisseur sans PRM C2-C4 n'en reçoit jamais) —
    # absente du socle, landée seulement par les scénarios qui la demandent.
    "raw_r17": xml_vers_dict((FIXTURES / "r17_xsd.xml").read_bytes()),
}

# Une ligne saine par flux requis (audit_sequences union les 7 tables) — sert de socle,
# overridée scénario par scénario par `_construire_audit`.
_ZIPS_SAINS = {
    "raw_c15": "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_00001_20240530050823.zip",
    "raw_r15": "17X100A100A0001A_R15_17X000001117366M_GRD-F139_0321_00001_20140923034411.zip",
    "raw_f12": "ENEDIS_F12_17X000001117366M_GRD-F139_0322_00001_D_30_20240601183412.zip",
    "raw_f15": "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0321_C_M_1_P_00001_20140923034411.zip",
    "raw_r151": "ERDF_R151_17X000001117366M_GRD-F139_108529521_00001_Q_00001_00001_20260608030716.zip",
    "raw_c12": "ENEDIS_C12_17X000001117366M_GRD-F139_00001_20240401091056.zip",
    "raw_affaires": "ENEDIS_X12_17X000001117366M_00001_20240401091056.zip",
}


def _construire_audit(tmp_path, overrides: dict[str, list[dict]]) -> list[dict]:
    """Lande une ligne saine par flux requis (overridée par `overrides`), bâtit
    `+audit_sequences`, retourne les lignes de la vue (liste de dicts)."""
    import dlt

    from electricore.ingestion.raw_landing import lander_documents_bruts

    db_path = tmp_path / "flux.duckdb"
    pipeline = dlt.pipeline(
        pipeline_name="test_audit_sequences",
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name="flux_raw",
    )
    for raw in [*_ZIPS_SAINS, *(r for r in overrides if r not in _ZIPS_SAINS)]:
        zip_sain = _ZIPS_SAINS.get(raw)
        documents = overrides.get(
            raw,
            [
                {
                    "file_name": f"{raw}_defaut.xml",
                    "modification_date": "2026-01-01T00:00:00",
                    "content": _CONTENUS[raw],
                    "_source_zip": zip_sain,
                }
            ],
        )
        lander_documents_bruts(pipeline, raw, documents)

    res = _invoke(["build", "--select", "+audit_sequences"], db_path, tmp_path)
    assert res.success, f"dbt build +audit_sequences a échoué : {res.exception}"

    con = duckdb.connect(str(db_path))
    cur = con.execute("select * from flux_enedis.audit_sequences")
    cols = [d[0] for d in cur.description]
    lignes = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    con.close()
    return lignes


def _doc(raw: str, file_name: str, zip_name: str) -> dict:
    return {
        "file_name": file_name,
        "modification_date": "2026-01-01T00:00:00",
        "content": _CONTENUS[raw],
        "_source_zip": zip_name,
    }


def test_socle_sans_anomalie(tmp_path):
    """Un landing entièrement sain (une archive par clé, aucun trou) ne produit AUCUNE
    ligne de type 'trou' — seule la queue invérifiable de chaque clé est présente
    (jamais 0 ligne du tout : le dernier numéro observé est toujours signalé)."""
    lignes = _construire_audit(tmp_path, {})
    types = {ligne["type_anomalie"] for ligne in lignes}
    assert "trou" not in types
    assert "nom_non_reconnu" not in types
    assert "intra_zip_incomplet" not in types
    assert "queue_inverifiable" in types  # jamais 0 ligne : la queue est toujours signalée


def test_trou_franc_detecte(tmp_path):
    """Un numéro absent ENTRE deux numéros observés d'une même clé C15 → 'trou'."""
    prefix = "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_{seq}_2024010{j}000000.zip"
    docs = [
        _doc("raw_c15", "c15_1.xml", prefix.format(seq="00001", j=1)),
        _doc("raw_c15", "c15_2.xml", prefix.format(seq="00002", j=2)),
        # 00003 manque
        _doc("raw_c15", "c15_4.xml", prefix.format(seq="00004", j=4)),
    ]
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    trous = [ligne for ligne in lignes if ligne["flux"] == "C15" and ligne["type_anomalie"] == "trou"]
    assert len(trous) == 1
    assert trous[0]["seq_ou_plage"] == "00003"
    assert trous[0]["cle_sequence"] == "C15|GRD-F139|0327"


def test_loader_lit_la_vue(tmp_path):
    """Le loader `audit_sequences` (#788) lit la vue construite par dbt."""
    from electricore.core.loaders import audit_sequences

    prefix = "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_{seq}_2024010{j}000000.zip"
    docs = [_doc("raw_c15", f"c15_{s}.xml", prefix.format(seq=f"0000{s}", j=s)) for s in (1, 3)]
    _construire_audit(tmp_path, {"raw_c15": docs})
    # Copie au même nom (catalogue de la vue) : dbt garde sa connexion ouverte dans le process.
    copie = tmp_path / "lecture" / "flux.duckdb"
    copie.parent.mkdir()
    for fichier in tmp_path.glob("flux.duckdb*"):  # base + WAL non checkpointé
        shutil.copy(fichier, copie.parent / fichier.name)
    lues = audit_sequences(copie).collect()
    assert lues.filter(type_anomalie="trou").select("flux", "seq_ou_plage").rows() == [("C15", "00002")]


def test_redemarrage_f15_ginko_v2_pas_un_trou(tmp_path):
    """Un redémarrage à 00001 (F15/Ginko v2) — numéro qui repart en arrière
    CHRONOLOGIQUEMENT — n'est PAS un trou."""
    docs = [
        _doc(
            "raw_f15",
            "f15_1.xml",
            "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0321_C_M_1_P_99998_20240101000000.zip",
        ),
        _doc(
            "raw_f15",
            "f15_2.xml",
            "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0321_C_M_1_P_99999_20240102000000.zip",
        ),
        _doc(
            "raw_f15",
            "f15_3.xml",
            "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0321_C_M_1_P_00001_20240201000000.zip",
        ),
    ]
    lignes = _construire_audit(tmp_path, {"raw_f15": docs})
    trous_f15 = [ligne for ligne in lignes if ligne["flux"] == "F15" and ligne["type_anomalie"] == "trou"]
    assert trous_f15 == []
    # La queue invérifiable suit le redémarrage (le numéro le plus RÉCENT, pas le plus grand).
    queue_f15 = [ligne for ligne in lignes if ligne["flux"] == "F15" and ligne["type_anomalie"] == "queue_inverifiable"]
    assert len(queue_f15) == 1
    assert queue_f15[0]["seq_ou_plage"] == "00001"


def test_queue_toujours_signalee_jamais_saine(tmp_path):
    """Le dernier numéro observé d'une clé est TOUJOURS en 'queue_inverifiable' —
    même sur un landing par ailleurs sans aucun trou (jamais déclaré sain)."""
    docs = [
        _doc(
            "raw_c15",
            "c15_1.xml",
            "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_00001_20240101000000.zip",
        ),
        _doc(
            "raw_c15",
            "c15_2.xml",
            "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_00002_20240102000000.zip",
        ),
    ]
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    queues = [ligne for ligne in lignes if ligne["flux"] == "C15" and ligne["type_anomalie"] == "queue_inverifiable"]
    assert len(queues) == 1
    assert queues[0]["seq_ou_plage"] == "00002"


def test_nom_de_zip_non_reconnu_jamais_ignore(tmp_path):
    """Un nom de zip hors nomenclature apparaît dans la vue avec le type dédié — jamais
    silencieusement ignoré."""
    docs = [
        _doc("raw_c15", "c15_ok.xml", _ZIPS_SAINS["raw_c15"]),
        _doc("raw_c15", "c15_bizarre.xml", "un_nom_de_zip_totalement_hors_nomenclature.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    non_reconnus = [ligne for ligne in lignes if ligne["type_anomalie"] == "nom_non_reconnu"]
    assert len(non_reconnus) == 1
    assert non_reconnus[0]["seq_ou_plage"] == "un_nom_de_zip_totalement_hors_nomenclature.zip"
    assert non_reconnus[0]["cle_sequence"] is None


def test_intra_zip_rang_manquant_detecte(tmp_path):
    """Un zip C15 dont le compteur intra-zip `_XXXXX_YYYYY` annonce 3 fichiers mais dont
    seuls 2 ont atterri en base → 'intra_zip_incomplet' (échec de linéarisation isolé
    que l'escalade d'échec de chaîne tolère)."""
    zip_name = "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_00001_20240101000000.zip"
    docs = [
        _doc("raw_c15", "17X100A100A0001A_C15_17X000001117366M_GRD-F139_00017_00001_00003.xml", zip_name),
        _doc("raw_c15", "17X100A100A0001A_C15_17X000001117366M_GRD-F139_00017_00002_00003.xml", zip_name),
        # rang 00003 manque (annoncé par YYYYY=00003)
    ]
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    incomplets = [
        ligne for ligne in lignes if ligne["flux"] == "C15" and ligne["type_anomalie"] == "intra_zip_incomplet"
    ]
    assert len(incomplets) == 1
    assert zip_name in incomplets[0]["seq_ou_plage"]
    assert "2/3" in incomplets[0]["seq_ou_plage"]


def test_intra_zip_complet_pas_d_anomalie(tmp_path):
    """Les 3 rangs 1..3 annoncés sont tous landés → pas d'anomalie intra-zip."""
    zip_name = "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_00001_20240101000000.zip"
    docs = [
        _doc("raw_c15", "17X100A100A0001A_C15_17X000001117366M_GRD-F139_00017_00001_00003.xml", zip_name),
        _doc("raw_c15", "17X100A100A0001A_C15_17X000001117366M_GRD-F139_00017_00002_00003.xml", zip_name),
        _doc("raw_c15", "17X100A100A0001A_C15_17X000001117366M_GRD-F139_00017_00003_00003.xml", zip_name),
    ]
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    incomplets = [ligne for ligne in lignes if ligne["type_anomalie"] == "intra_zip_incomplet"]
    assert incomplets == []


def test_r151_inter_zips_rang_manquant_detecte(tmp_path):
    """R151 : le compteur est INTER-zips (un XML par zip). 2 zips annoncés (YYYYY=00002)
    pour la même séquence, un seul atterri → 'intra_zip_incomplet'."""
    docs = [
        _doc(
            "raw_r151",
            "r151_1.xml",
            "ERDF_R151_17X000001117366M_GRD-F139_108529521_00794_Q_00001_00002_20260608030716.zip",
        ),
        # zip XXXXX=00002/00002 jamais atterri
    ]
    lignes = _construire_audit(tmp_path, {"raw_r151": docs})
    incomplets = [
        ligne for ligne in lignes if ligne["flux"] == "R151" and ligne["type_anomalie"] == "intra_zip_incomplet"
    ]
    assert len(incomplets) == 1
    assert "1/2" in incomplets[0]["seq_ou_plage"]


def test_r151_inter_zips_complet_pas_d_anomalie(tmp_path):
    docs = [
        _doc(
            "raw_r151",
            "r151_1.xml",
            "ERDF_R151_17X000001117366M_GRD-F139_108529521_00794_Q_00001_00002_20260608030716.zip",
        ),
        _doc(
            "raw_r151",
            "r151_2.xml",
            "ERDF_R151_17X000001117366M_GRD-F139_108529521_00794_Q_00002_00002_20260608030823.zip",
        ),
    ]
    lignes = _construire_audit(tmp_path, {"raw_r151": docs})
    incomplets = [
        ligne for ligne in lignes if ligne["flux"] == "R151" and ligne["type_anomalie"] == "intra_zip_incomplet"
    ]
    assert incomplets == []


def test_x13_derive_du_nom_de_zip(tmp_path):
    """`raw_affaires` sert X12 ET X13, distingués par le nom de zip (même convention que
    `stg_affaires` sur file_name) : une clé de séquence X13 apparaît sous flux='X13'."""
    docs = [
        _doc("raw_affaires", "x13.xml", "ENEDIS_X13_17X000001117366M_00001_20240401091056.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_affaires": docs})
    cles_x13 = {ligne["cle_sequence"] for ligne in lignes if ligne["flux"] == "X13"}
    assert any(cle is not None and cle.startswith("X13|") for cle in cles_x13)


def test_x12_nommage_v2_5_0_reconnu_sans_faux_trou(tmp_path):
    """GUI.0322 v2.5.0 (07/05/2026) insère le numéro de contrat dans le nom d'archive
    (`ENEDIS_X12_<EIC>_<num_contrat>_<num_seq>_<horodate>`). Ces noms sont reconnus, et la
    séquence reste propre au couple destinataire × flux (§5.1.1) : la bascule de nommage
    au milieu d'une séquence ne crée ni faux trou ni nouvelle clé (#762)."""
    docs = [
        _doc("raw_affaires", "x12_1.xml", "ENEDIS_X12_17X000001117366M_00041_20260505091056.zip"),
        _doc("raw_affaires", "x12_2.xml", "ENEDIS_X12_17X000001117366M_00042_20260506091056.zip"),
        _doc("raw_affaires", "x12_3.xml", "ENEDIS_X12_17X000001117366M_GRD-F139_00043_20260507091056.zip"),
        _doc("raw_affaires", "x12_4.xml", "ENEDIS_X12_17X000001117366M_GRD-F139_00044_20260508091056.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_affaires": docs})
    x12 = [ligne for ligne in lignes if ligne["flux"] == "X12"]
    assert [ligne["type_anomalie"] for ligne in x12] == ["queue_inverifiable"]
    assert x12[0]["cle_sequence"] == "X12|17X000001117366M"
    assert x12[0]["seq_ou_plage"] == "00044"


def test_data_test_severity_warn_zero_anomalie_sur_landing_partiel(tmp_path):
    """Le data test `aucune_anomalie` tourne en `warn` : sur un landing avec un trou franc,
    `dbt build` reste GLOBALEMENT réussi (warning, pas d'échec) — c'est l'invariant du
    critère d'acceptation (le job ne casse jamais dessus)."""
    prefix = "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_{seq}_2024010{j}000000.zip"
    docs = [
        _doc("raw_c15", "c15_1.xml", prefix.format(seq="00001", j=1)),
        _doc("raw_c15", "c15_3.xml", prefix.format(seq="00003", j=3)),
    ]
    # `_construire_audit` asserte déjà `res.success` — un data test `warn` qui ferait
    # échouer le build romprait ce test avant même d'atteindre les assertions ci-dessous.
    lignes = _construire_audit(tmp_path, {"raw_c15": docs})
    assert any(ligne["type_anomalie"] == "trou" for ligne in lignes)


def test_base_saine_aucune_anomalie_actionnable(tmp_path):
    """Pas de trou dans le vérifiable = valide : sur un landing sain, la vue ne contient
    QUE des queues (état permanent de toute séquence ouverte, exclues du data test warn) —
    le warn est discriminant : silencieux ici, il ne tire que sur une anomalie actionnable."""
    lignes = _construire_audit(tmp_path, {})
    assert lignes, "une queue par clé de séquence est attendue même sur base saine"
    assert {ligne["type_anomalie"] for ligne in lignes} == {"queue_inverifiable"}


# --- #649 : témoin XML (le numéro de séquence est aussi dans le nom des XML atterris) ---

_F15_0327 = "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0327_C_B_1_P"


def test_relivraison_zip_tronque_pas_de_faux_trou(tmp_path):
    """Scénario de terrain (EDN, 21/07) : la facture 00030 a été re-livrée dans un zip au
    nom TRONQUÉ (sans séquence ni horodate) ; le merge dlt sur `file_name` a gardé ce
    `_source_zip`-là. Le XML `…_00030_FA.xml` porte le numéro → AUCUN trou 00030. Le zip
    tronqué reste un `nom_non_reconnu` (son juste statut)."""
    docs = [
        _doc("raw_f15", f"{_F15_0327}_00029_FA.xml", f"{_F15_0327}_00029_20250109052003.zip"),
        _doc("raw_f15", f"{_F15_0327}_00030_FA.xml", f"{_F15_0327}.zip"),
        _doc("raw_f15", f"{_F15_0327}_00031_FA.xml", f"{_F15_0327}_00031_20250111052003.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_f15": docs})
    f15 = [ligne for ligne in lignes if ligne["flux"] == "F15"]
    assert [ligne for ligne in f15 if ligne["type_anomalie"] == "trou"] == []
    assert [ligne["seq_ou_plage"] for ligne in f15 if ligne["type_anomalie"] == "nom_non_reconnu"] == [
        f"{_F15_0327}.zip"
    ]
    queues = [ligne["seq_ou_plage"] for ligne in f15 if ligne["type_anomalie"] == "queue_inverifiable"]
    assert queues == ["00031"]


def test_temoin_xml_detail_fl_suffit(tmp_path):
    """Le témoin vaut aussi pour un fichier de détail `_FL_XXXXX_YYYYY` (F15)."""
    docs = [
        _doc("raw_f15", f"{_F15_0327}_00029_FA.xml", f"{_F15_0327}_00029_20250109052003.zip"),
        _doc("raw_f15", f"{_F15_0327}_00030_FL_00001_00001.xml", f"{_F15_0327}.zip"),
        _doc("raw_f15", f"{_F15_0327}_00031_FA.xml", f"{_F15_0327}_00031_20250111052003.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_f15": docs})
    assert not any(ligne["flux"] == "F15" and ligne["type_anomalie"] == "trou" for ligne in lignes)


# (raw, flux, zip daté {seq}/{j}, zip tronqué, XML {seq}) — une forme de nom XML par
# flux porteur d'une règle `xml` dans la macro (F15 couvert plus haut).
_TEMOINS_XML = [
    (
        "raw_c15",
        "C15",  # guide SGE C15 §4.1.2 : `…_<seq>_XXXXX_YYYYY.xml`
        "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_{seq}_2024010{j}000000.zip",
        "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327.zip",
        "17X100A100A0001A_C15_17X000001117366M_GRD-F139_0327_{seq}_00001_00001.xml",
    ),
    (
        "raw_r15",
        "R15",
        "17X100A100A0001A_R15_17X000001117366M_GRD-F139_0321_{seq}_2014092{j}034411.zip",
        "17X100A100A0001A_R15_17X000001117366M_GRD-F139_0321.zip",
        "17X100A100A0001A_R15_17X000001117366M_GRD-F139_0321_{seq}_00001_00001.xml",
    ),
    (
        "raw_c12",
        "C12",
        "ENEDIS_C12_17X000001117366M_GRD-F139_{seq}_2024040{j}091056.zip",
        "ENEDIS_C12_17X000001117366M_GRD-F139.zip",
        "ENEDIS_C12_17X000001117366M_GRD-F139_{seq}_00001_00001.xml",
    ),
    (
        "raw_f12",
        "F12",  # facture hors numérotation `…_<seq>_FA.xml`
        "ENEDIS_F12_17X000001117366M_GRD-F139_0322_{seq}_D_30_2024060{j}183412.zip",
        "ENEDIS_F12_17X000001117366M_GRD-F139_0322.zip",
        "ENEDIS_F12_17X000001117366M_GRD-F139_0322_{seq}_FA.xml",
    ),
    (
        "raw_affaires",
        "X12",  # `<num_contrat>` avant la séquence dans le XML, absent du zip
        "ENEDIS_X12_17X000001117366M_{seq}_2024093{j}000000.zip",
        "ENEDIS_X12_17X000001117366M.zip",
        "ENEDIS_X12_17X000001117366M_GRD-F139_{seq}_00001_00001.xml",
    ),
    (
        "raw_affaires",
        "X13",
        "ENEDIS_X13_17X000001117366M_{seq}_2024093{j}000000.zip",
        "ENEDIS_X13_17X000001117366M.zip",
        "ENEDIS_X13_17X000001117366M_GRD-F139_{seq}_00001_00001.xml",
    ),
]


@pytest.mark.parametrize(
    ("raw", "flux", "zip_date", "zip_tronque", "xml"), _TEMOINS_XML, ids=[t[1] for t in _TEMOINS_XML]
)
def test_temoin_xml_par_flux_zip_tronque(tmp_path, raw, flux, zip_date, zip_tronque, xml):
    """Le XML du numéro du milieu, atterri sous un zip TRONQUÉ, suffit à éteindre le trou
    — prouve que la regexp `xml` de chaque flux reconnaît un nom de XML réel."""
    docs = [
        _doc(raw, xml.format(seq="00001"), zip_date.format(seq="00001", j=1)),
        _doc(raw, xml.format(seq="00002"), zip_tronque),
        _doc(raw, xml.format(seq="00003"), zip_date.format(seq="00003", j=3)),
    ]
    lignes = _construire_audit(tmp_path, {raw: docs})
    assert [ligne for ligne in lignes if ligne["flux"] == flux and ligne["type_anomalie"] == "trou"] == []
    queues = [
        ligne["seq_ou_plage"]
        for ligne in lignes
        if ligne["flux"] == flux and ligne["type_anomalie"] == "queue_inverifiable"
    ]
    assert queues == ["00003"]


def test_vrai_trou_x12_survit_au_temoin_xml(tmp_path):
    """Un vrai trou (numéro absent des zips ET des XML) reste détecté — les trous X12/X13
    réels (perte de réception) ne sont pas éteints par le second témoin."""
    zips = "ENEDIS_X12_17X000001117366M_{seq}_2024093{j}000000.zip"
    xmls = "ENEDIS_X12_17X000001117366M_GRD-F139_{seq}_00001_00001.xml"
    docs = [
        _doc("raw_affaires", xmls.format(seq="00180"), zips.format(seq="00180", j=0)),
        # 00181 : ni zip ni XML
        _doc("raw_affaires", xmls.format(seq="00182"), zips.format(seq="00182", j=1)),
    ]
    lignes = _construire_audit(tmp_path, {"raw_affaires": docs})
    trous = [ligne for ligne in lignes if ligne["flux"] == "X12" and ligne["type_anomalie"] == "trou"]
    assert [t["seq_ou_plage"] for t in trous] == ["00181"]


def test_temoin_xml_sans_horodate_ne_casse_pas_le_redemarrage(tmp_path):
    """Un témoin XML sans horodate (zip tronqué) ne casse ni le découpage en segments
    (redémarrage F15/Ginko v2) ni la queue chronologique."""
    base = "17X100A100A0001A_F15_17X000001117366M_GRD-F139_0321_C_M_1_P"
    docs = [
        _doc("raw_f15", f"{base}_99998_FA.xml", f"{base}_99998_20240101000000.zip"),
        _doc("raw_f15", f"{base}_99999_FA.xml", f"{base}.zip"),
        _doc("raw_f15", f"{base}_00001_FA.xml", f"{base}_00001_20240201000000.zip"),
        _doc("raw_f15", f"{base}_00002_FA.xml", f"{base}_00002_20240301000000.zip"),
    ]
    lignes = _construire_audit(tmp_path, {"raw_f15": docs})
    f15 = [ligne for ligne in lignes if ligne["flux"] == "F15"]
    assert [ligne for ligne in f15 if ligne["type_anomalie"] == "trou"] == []
    assert [ligne["seq_ou_plage"] for ligne in f15 if ligne["type_anomalie"] == "queue_inverifiable"] == ["00002"]


_ZIP_R17 = "ENEDIS_R17_17X000001117366M_GRD-F139_{seq}_2024010{j}000000.zip"


def test_r17_trou_detecte_des_que_sa_table_brute_existe(tmp_path):
    """#647 : R17 entre dans la vue dès que `raw_r17` est landée — la règle de la macro
    (destinataire×contrat, sans segment DIR) s'applique sans modification."""
    docs = [
        _doc("raw_r17", "r17_1.xml", _ZIP_R17.format(seq="00001", j=1)),
        # 00002 manque
        _doc("raw_r17", "r17_3.xml", _ZIP_R17.format(seq="00003", j=3)),
    ]
    lignes = _construire_audit(tmp_path, {"raw_r17": docs})
    r17 = [ligne for ligne in lignes if ligne["flux"] == "R17"]
    assert not any(ligne["type_anomalie"] == "nom_non_reconnu" for ligne in r17)
    trous = [ligne for ligne in r17 if ligne["type_anomalie"] == "trou"]
    assert [(t["cle_sequence"], t["seq_ou_plage"]) for t in trous] == [("R17|17X000001117366M|GRD-F139", "00002")]


def test_r17_intra_zip_rang_manquant_detecte(tmp_path):
    """Les XML d'un zip R17 portent le compteur intra-zip `_XXXXX_YYYYY` : un rang
    annoncé mais jamais atterri → 'intra_zip_incomplet' (#647)."""
    zip_name = _ZIP_R17.format(seq="00001", j=1)
    docs = [_doc("raw_r17", "ENEDIS_R17_17X000001117366M_GRD-F139_00001_00001_00002.xml", zip_name)]
    lignes = _construire_audit(tmp_path, {"raw_r17": docs})
    incomplets = [
        ligne for ligne in lignes if ligne["flux"] == "R17" and ligne["type_anomalie"] == "intra_zip_incomplet"
    ]
    assert len(incomplets) == 1
    assert "1/2" in incomplets[0]["seq_ou_plage"]
