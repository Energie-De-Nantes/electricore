"""Cadrans temporels : liste canonique et convention de nommage des colonnes.

Source unique du concept *Cadran* (cf. CONTEXT.md) côté code : la liste des
8 cadrans, la relation de synthèse saison haute/basse → cadran principal, et
les constructeurs de noms de colonnes au format `grandeur_cadran_unité`
(issue #119).

Importable par pipelines, builds et loaders (ADR-0019). Les expressions
Polars qui consomment ces noms restent dans `core/pipelines/`.

SOURCE UNIQUE du fan-out cadran (ADR-0035 §1) : `CADRANS` est importé par les
schémas Pandera des relevés (`RelevéIndex`/`ChronologieReleves` en dérivent leurs
colonnes `index_*_kwh`) et **injecté** côté dbt via la var `cadrans_releve`
(dbt_project.yml → macro `pivot_cadrans`). La cohérence des deux côtés est prouvée
par `tests/ingestion/test_cadrans_source_unique.py` — la liste cesse d'être recopiée.

Deux listes en dérivent ou s'y adossent (#837) : `CADRANS_PRINCIPAUX` (grain après synthèse,
lu par les schémas mensuels et le contrat méta-périodes) et `CADRANS_PAR_FAMILLE` (lu par
l'estimation de provision et la validation des relevés). Le paquet client, qui ne peut pas
importer ce module, est vérifié par `tests/architecture/test_client_cadrans.py`.
"""

# Les 8 cadrans canoniques : Base (tarif unique), HP/HC (heures pleines /
# creuses), le découpage 4 cadrans croisant saison (Haute = nov-mars,
# Basse = avr-oct) et plage horaire — obligatoire en C4, utilisé en Tempo/EJP —,
# et Pointe (options C4/HTA « avec pointe », ADR-0061), hors relation de synthèse.
CADRANS: tuple[str, ...] = ("base", "hp", "hc", "hph", "hch", "hpb", "hcb", "pointe")

# Relation de synthèse : un cadran principal s'obtient en sommant ses
# sous-cadrans saisonniers (hp ← hph + hpb, hc ← hch + hcb).
SOUS_CADRANS: dict[str, tuple[str, str]] = {
    "hp": ("hph", "hpb"),
    "hc": ("hch", "hcb"),
}

# Cadrans principaux (cf. CONTEXT.md) : ceux qui ne sont le sous-cadran d'aucun autre
# (base, hp, hc, pointe), dans l'ordre de CADRANS. Le grain une fois la synthèse faite ;
# la pointe en fait partie parce qu'elle n'entre pas dans la synthèse.
CADRANS_PRINCIPAUX: tuple[str, ...] = tuple(c for c in CADRANS if not any(c in sous for sous in SOUS_CADRANS.values()))


def _verifier(cadran: str) -> str:
    if cadran not in CADRANS:
        raise ValueError(f"Cadran inconnu : {cadran!r} (cadrans canoniques : {', '.join(CADRANS)})")
    return cadran


def col_energie(cadran: str) -> str:
    """Nom de la colonne d'énergie d'un cadran (ex : `energie_hp_kwh`)."""
    return f"energie_{_verifier(cadran)}_kwh"


def col_index(cadran: str) -> str:
    """Nom de la colonne d'index d'un cadran (ex : `index_hp_kwh`)."""
    return f"index_{_verifier(cadran)}_kwh"


# Table DI→famille (ADR-0035 §1, #603) : SOURCE UNIQUE du mapping entre l'identifiant
# calendrier distributeur Enedis (`Id_Calendrier_Distributeur`, natif C15/R151/R64/R15) et
# la *Famille de cadrans* du glossaire (CONTEXT.md) — le calendrier de comptage débarrassé
# de l'identifiant Enedis. Les 3 valeurs connues ; tout DI hors de cette table est inconnu.
FAMILLES_CADRANS: dict[str, str] = {
    "DI000001": "base",
    "DI000002": "hp_hc",
    "DI000003": "4_cadrans",
}

# Cadrans portés par chaque famille de cadrans (#837) : ce que le compteur mesure sous ce
# calendrier. Lu par l'estimation de provision (profondeurs) et la validation des relevés
# (index requis par DI). La pointe n'appartient à aucune famille de calendrier.
CADRANS_PAR_FAMILLE: dict[str, tuple[str, ...]] = {
    "base": ("base",),
    "hp_hc": ("hp", "hc"),
    "4_cadrans": ("hph", "hch", "hpb", "hcb"),
}


def famille_cadrans(id_calendrier_distributeur: str | None) -> str | None:
    """Famille de cadrans d'un relevé, dérivée de son `id_calendrier_distributeur`.

    `None` si le calendrier est absent (null) ou hors des trois DI connus — au consommateur
    (Odoo) de garder son inférence en repli dans ce cas.
    """
    if id_calendrier_distributeur is None:
        return None
    return FAMILLES_CADRANS.get(id_calendrier_distributeur)
