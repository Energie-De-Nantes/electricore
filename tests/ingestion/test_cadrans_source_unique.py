"""Source unique du fan-out cadran (ADR-0035 §1, #292).

`core/models/cadrans.py` est le propriétaire unique du vocabulaire des 8 cadrans
(`index_*_kwh`). Côté dbt il est *injecté* via la var `cadrans_releve` ; côté cœur
il est *importé* par Pandera (`RelevéIndex` dérive ses colonnes d'index de `CADRANS`).
Ces tests prouvent l'**unicité de la décision** : la liste cesse d'être recopiée à la
main (~7 fois) ; toute dérive entre les deux côtés rougit.
"""

import csv
import re
from pathlib import Path

import yaml

from electricore.api.services.meta_periodes_service import COLONNES_CONTRAT
from electricore.core.models.aggregates import EnergieMensuel
from electricore.core.models.cadrans import (
    CADRANS,
    CADRANS_PAR_FAMILLE,
    CADRANS_PRINCIPAUX,
    FAMILLES_CADRANS,
    col_energie,
    col_index,
)
from electricore.core.models.periode_energie import PeriodeEnergie
from electricore.core.models.periode_meta import PeriodeMeta
from electricore.core.models.provision import PROFONDEURS, EnergieParPeriodeR67, EstimationProvision
from electricore.core.models.releve_index import RelevéIndex

RACINE = Path(__file__).parents[2]
PROJET_DBT = RACINE / "electricore" / "ingestion" / "dbt"


def test_var_dbt_cadrans_egale_cadrans_py():
    """La var dbt `cadrans_releve` (injectée dans la macro de fan-out) est EXACTEMENT
    `CADRANS` — même liste, même ordre. C'est l'unique déclaration côté dbt."""
    projet = yaml.safe_load((PROJET_DBT / "dbt_project.yml").read_text())
    cadrans_dbt = projet["vars"]["cadrans_releve"]

    assert cadrans_dbt == list(CADRANS)


def test_releve_index_derive_ses_index_de_cadrans_py():
    """Le contrat Pandera `RelevéIndex` porte EXACTEMENT les colonnes d'index dérivées
    de `CADRANS` (plus aucune `index_*` hand-listée) — ni plus, ni moins."""
    colonnes = set(RelevéIndex.to_schema().columns)
    index_attendus = {col_index(c) for c in CADRANS}

    assert index_attendus <= colonnes, f"colonnes d'index manquantes : {index_attendus - colonnes}"
    index_presents = {c for c in colonnes if c.startswith("index_") and c.endswith("_kwh")}
    assert index_presents == index_attendus, f"index hors cadrans.py : {index_presents - index_attendus}"


def test_correspondance_classe_cadran_vise_les_cadrans_du_coeur():
    """Seed de correspondance classe temporelle → cadran (ADR-0061, #813) : chaque cadran
    visé appartient à `CADRANS`, chaque ligne cite sa source, la clé (code de classe seul)
    est unique, et les 7 codes identiques aux cadrans y sont."""
    with (PROJET_DBT / "seeds" / "correspondance_classe_cadran.csv").open(encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    classes = [ligne["classe_temporelle"] for ligne in lignes]

    assert lignes
    assert {ligne["cadran"] for ligne in lignes} <= set(CADRANS)
    assert all(ligne["source"].strip() for ligne in lignes)
    assert len(classes) == len(set(classes))
    assert {c.upper(): c for c in CADRANS}.items() <= {(x["classe_temporelle"], x["cadran"]) for x in lignes}


def test_correspondance_p_et_pointe_vont_sur_le_cadran_pointe():
    """P (R64 C1-C4) et Pointe (R67 C4) sont la classe de pointe du guide C12 §5.2 (ADR-0061, #819).
    La clé du seed est en majuscules : la couche longue compare sur `upper(classe)`."""
    with (PROJET_DBT / "seeds" / "correspondance_classe_cadran.csv").open(encoding="utf-8") as f:
        correspondance = {ligne["classe_temporelle"]: ligne["cadran"] for ligne in csv.DictReader(f)}

    assert correspondance["P"] == "pointe"
    assert correspondance["POINTE"] == "pointe"


# --- Cadrans principaux, familles de cadrans, schémas dérivés (#837) ---------------------


def test_cadrans_principaux_sont_les_cadrans_moins_les_sous_cadrans():
    """Le grain après synthèse (hp ← hph + hpb, hc ← hch + hcb) ; la pointe n'y entre pas."""
    assert CADRANS_PRINCIPAUX == ("base", "hp", "hc", "pointe")


def test_cadrans_par_famille_couvre_les_familles_du_calendrier():
    """Une entrée par *famille de cadrans* (table DI → famille) ; pointe hors calendrier."""
    assert tuple(CADRANS_PAR_FAMILLE) == tuple(dict.fromkeys(FAMILLES_CADRANS.values()))
    assert CADRANS_PAR_FAMILLE == {"base": ("base",), "hp_hc": ("hp", "hc"), "4_cadrans": ("hph", "hch", "hpb", "hcb")}
    assert PROFONDEURS == tuple(CADRANS_PAR_FAMILLE)


def _energies(colonnes) -> set[str]:
    return {c for c in colonnes if c.startswith("energie_") and c.endswith("_kwh")}


def test_schemas_pandera_derivent_leurs_energies_des_cadrans():
    """Chaque schéma porte exactement les énergies de son vocabulaire, ni plus ni moins."""
    attendus = {
        PeriodeEnergie: {col_energie(c) for c in CADRANS},
        EnergieMensuel: {col_energie(c) for c in CADRANS_PRINCIPAUX},
        PeriodeMeta: {col_energie(c) for c in CADRANS_PRINCIPAUX},
        EstimationProvision: {col_energie(c) for c in CADRANS}
        | {col_energie(c).replace("_kwh", "_mensuel_kwh") for c in CADRANS},
        EnergieParPeriodeR67: {col_energie(c) for c in CADRANS},
    }
    for schema, energies in attendus.items():
        assert _energies(schema.to_schema().columns) == energies, schema.__name__


def test_colonnes_du_contrat_meta_periodes_derivent_des_cadrans_principaux():
    """Même liste, même ordre : l'ordre entre dans les empreintes `source_hash`."""
    energies = [c for c in COLONNES_CONTRAT if c in _energies(COLONNES_CONTRAT)]

    assert energies == [col_energie(c) for c in CADRANS_PRINCIPAUX]


def test_ete_saison_basse_n_est_ecrite_que_dans_le_seed():
    """L'équivalence « été = saison basse » (HPE → hpb, HCE → hcb) n'existe que dans le
    seed (ADR-0061, #839) : aucun modèle ni macro dbt n'écrit HPE ou HCE en littéral SQL
    (un `case … when 'HPE' then 'hpb'` recopié à la main). Commentaires ignorés."""

    fautifs = []
    for sql in sorted([*(PROJET_DBT / "models").rglob("*.sql"), *(PROJET_DBT / "macros").rglob("*.sql")]):
        code = re.sub(r"--[^\n]*|\{#.*?#\}", "", sql.read_text(encoding="utf-8"), flags=re.S)
        if re.search(r"'(HPE|HCE)'", code, flags=re.I):
            fautifs.append(sql.relative_to(PROJET_DBT).as_posix())

    assert not fautifs, f"correspondance de classe écrite à la main (passer par le seed) : {fautifs}"
