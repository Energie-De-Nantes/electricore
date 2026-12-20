"""
Fonctions helpers pour DuckDB - API fonctionnelle.

Ce module fournit des shortcuts pour créer des DuckDBQuery sur les flux
Enedis les plus courants.

Toutes les fonctions factory sont pures : elles prennent des paramètres
optionnels et retournent un DuckDBQuery configuré.
"""

from pathlib import Path

from .descriptor import FluxDescriptor
from .query import DuckDBQuery, make_query
from .registry import FLUX_DESCRIPTORS, FluxInconnu

# =============================================================================
# API FLUIDE - FONCTIONS FACTORY PAR FLUX
# =============================================================================


def flux(nom: str, database_path: str | Path | None = None) -> DuckDBQuery:
    """Crée un DuckDBQuery pour un flux Enedis enregistré (résolution registre).

    Point d'entrée dynamique : résout `nom` dans `FLUX_DESCRIPTORS` et retourne le
    builder configuré. `nom` est une *extraction* (`c15`, `r151`, `r15`, `r15_acc`,
    `f15_detail`, `f12_detail`, `r64`, …), pas un flux — un flux donne 1..N extractions
    (ADR-0053). Le modèle de relevés canonique a sa propre factory `releves()`
    (ADR-0029), hors périmètre.

    Args:
        nom: Nom court du flux (clé de `FLUX_DESCRIPTORS`).
        database_path: Chemin vers la base DuckDB (optionnel).

    Returns:
        DuckDBQuery configuré pour le flux demandé.

    Raises:
        FluxInconnu: Si `nom` n'est pas un flux enregistré (le message nomme
            les flux disponibles). Le loader reste agnostique HTTP — c'est au
            caller transport de mapper sur un 404.

    Example:
        >>> df = flux("c15").filter({"pdl": ["PDL123"]}).limit(100).collect()
    """
    if nom not in FLUX_DESCRIPTORS:
        raise FluxInconnu(nom, sorted(FLUX_DESCRIPTORS))
    return make_query(FLUX_DESCRIPTORS[nom], database_path)


def c15(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les données flux C15 (historique périmètre).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux C15

    Example:
        >>> # Récupérer les événements récents
        >>> df = c15().filter({"Date_Evenement": ">= '2024-01-01'"}).limit(100).collect()
        >>>
        >>> # Filtrer par PDL spécifiques
        >>> lazy_df = c15().filter({"pdl": ["PDL123", "PDL456"]}).lazy()
    """
    return flux("c15", database_path)


def c12(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les données flux C12 (description contractuelle C2-C4).

    C12 porte la spine contractuelle des PRM >36 kVA : option tarifaire TURPE,
    puissances souscrites pivotées par cadran (Pointe/HPH/HCH/hpb/hcb/HP/HC/Base),
    utilisateur réseau (Raison_Sociale, Code_APE — proxy accise #226), profil,
    domaine de tension. Pas de Segment_Clientele natif (ADR-0051).

    Grain : une ligne par (PRM, bloc Type_Evenement, Situation_Contractuelle) —
    un même PRM peut donc remonter sur plusieurs lignes (ADR-0051, amendement #758).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux_c12

    Example:
        >>> # PDLs C4 par option tarifaire
        >>> df = c12().filter({"option_tarifaire_turpe": "BTSUPLU4"}).collect()
    """
    return flux("c12", database_path)


def r17(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour le flux R17 (index et consommations C2-C4, #647).

    Format long : une ligne par (relevé, type de mesure, classe temporelle) de la grille
    distributeur — `type_mesure` (EA active, ER réactive, PA puissance atteinte…),
    `unite_mesure`, `classe_temporelle` (Pointe, HPH, HCH, HPE, HCE…), `quantite`,
    `index_precedent`/`index_nouveau`, période `[date_debut, date_fin]`.

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux_r17

    Example:
        >>> # Énergie active d'un PDL C4
        >>> df = r17().filter({"pdl": "PDL123", "type_mesure": "EA"}).collect()
    """
    return flux("r17", database_path)


def r151(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les données flux R151 (relevés périodiques).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux R151

    Example:
        >>> # Relevés récents avec limite
        >>> df = r151().filter({"date_releve": ">= '2024-01-01'"}).limit(1000).collect()
    """
    return flux("r151", database_path)


def r15(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les données flux R15 (relevés avec événements).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux R15

    Example:
        >>> # Relevés avec situation contractuelle spécifique
        >>> df = r15().filter({"ref_situation_contractuelle": "REF123"}).collect()
    """
    return flux("r15", database_path)


def f15_detail(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour l'extraction `f15_detail` (factures F15 détaillées).

    `f15_detail` est le *détail* du flux F15 ; l'agrégat `f15` (factures agrégées,
    injection Odoo) est une extraction future, absente tant que `flux_f15` n'est pas
    matérialisé (glossaire *Flux vs Extraction*, ADR-0053).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour l'extraction `f15_detail`

    Example:
        >>> # Factures pour un PDL spécifique
        >>> df = f15_detail().filter({"pdl": "PDL123"}).collect()
        >>>
        >>> # Factures sur une période
        >>> df = f15_detail().filter({"date_facture": ">= '2024-01-01'"}).limit(100).collect()
    """
    return flux("f15_detail", database_path)


def f12_detail(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour l'extraction `f12_detail` (synthèse mensuelle de
    facturation distributeur, volumes agrégés).

    # ponytail: symétrie de registre, arbitrage revue d'architecture 07/2026 — ne pas
    # purger comme code mort (précédent #476) : cette factory n'a, à sa création, encore
    # aucun appelant — F12 est ingéré + servi par l'API mais était la seule asymétrie
    # structurelle du registre loaders.

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour l'extraction `f12_detail`

    Example:
        >>> df = f12_detail().filter({"pdl": "PDL123"}).collect()
    """
    return flux("f12_detail", database_path)


def r15_acc(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour l'extraction `r15_acc` (relevés d'autoconsommation R15).

    Seconde linéarisation du flux R15 (le même flux ingéré que `r15`, cf. glossaire
    *Flux vs Extraction*, ADR-0053) : énergies d'autoconsommation plutôt qu'index
    distributeur.

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour l'extraction `r15_acc`

    Example:
        >>> df = r15_acc().filter({"pdl": "PDL123"}).collect()
    """
    return flux("r15_acc", database_path)


def r64(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les données flux R64 (relevés JSON timeseries).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux R64

    Example:
        >>> # Relevés R64 récents
        >>> df = r64().filter({"date_releve": ">= '2024-01-01'"}).limit(100).collect()
        >>>
        >>> # Filtrer par PDL et type de relevé
        >>> df = r64().filter({"pdl": "PDL123", "type_releve": "AQ"}).collect()
    """
    return flux("r64", database_path)


def r67(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour le flux R67 (mesures facturantes, énergie par période).

    R67 (« mesures facturantes », prestation M023, ADR-0047) porte de l'énergie de
    consommation déjà différenciée par cadran, sur une période [debut, fin) — pas un
    index cumulé à un instant. C'est un ASSET PARALLÈLE : il n'est jamais unioné dans
    les relevés index (`releves`/`chronologie_releves`), il se lit directement ici. Son
    débouché tranché (#214) : amorcer (cold-start) la provision d'un mensualisé (#191).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux_r67

    Example:
        >>> # Mesures facturantes d'un PDL
        >>> df = r67().filter({"pdl": "PDL123"}).collect()
        >>>
        >>> # Périodes sur un horizon
        >>> df = r67().filter({"debut": ">= '2024-01-01'"}).collect()
    """
    return flux("r67", database_path)


def affaires(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour les affaires SGE (flux X12/X13, suivi opérationnel).

    Grain : un jalon d'avancement par ligne (dédupliqué sur (affaire_id, jalon_num)
    côté dbt). Lecture seule ; la vue « affaires ouvertes » (rollup non soldées +
    ancienneté) se calcule à la lecture via `core.pipelines.affaires.affaires_ouvertes`.

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour flux_affaires

    Example:
        >>> # Affaires initiées encore en cours
        >>> df = affaires().filter({"origine": "initiee", "statut": "COURS"}).collect()
    """
    return flux("affaires", database_path)


def releves(database_path: str | Path | None = None) -> DuckDBQuery:
    """
    Crée un DuckDBQuery pour le modèle de relevés canonique `releves` (ADR-0029).

    Modèle dbt transverse : union des sources de relevés harmonisées (C15, R64, R151),
    dédoublonnées même-source par clé métier. Depuis la bascule relevés canoniques
    (#248), c'est **l'unique** façon de lire les relevés côté cœur — l'ancien couple
    `releves()` (R151+R15) / `releves_harmonises()` (R151+R64), dont l'union vivait en
    SQL ici, a été retiré : l'arbitrage des sources est désormais porté par dbt.

    C'est l'entrée (côté cœur) de la chronologie qui arbitre la priorité des sources
    (C15 > R64 > R151), sélectionne les bornes de facturation et flag les manquants.

    Pas de validation Pandera ici : le contrat est porté par la chronologie en aval
    (`ChronologieReleves`), pas par le loader.

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour le modèle `releves`

    Example:
        >>> df = releves().collect()
        >>> r64_only = releves().filter({"source": "flux_R64"}).collect()
    """
    # `SELECT *` strict : le loader ne connaît aucun type (ADR-0035). Les index sont
    # matérialisés en BIGINT (kWh entiers, ADR-0034) par dbt et l'aval les lit en Int64 ;
    # le re-cast Float64 qui vivait ici est retiré. La parité dbt↔Pandera (RelevéIndex)
    # est prouvée par `test_releves_dbt_respecte_le_contrat_pandera`, plus assurée par ce
    # cast — c'est le garde-fou de frontière qui remplace la 3ᵉ déclaration de type.
    config = FluxDescriptor(
        flux_name="RELEVES_CANONIQUES",
        base_sql="SELECT * FROM flux_enedis.releves",
        transform=None,
        validator=None,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def spine_contrat(database_path: str | Path | None = None) -> DuckDBQuery:
    """Crée un DuckDBQuery pour le mart *spine* de la Chronologie du contrat (ADR-0041).

    Spine relationnelle assemblée en dbt (Class-Table Inheritance) : épine commune
    `(pdl, ref_situation_contractuelle, date_evenement, source, type_fait)` des faits d'une
    RSC — événements C15 ∪ grille FACTURATION (1ᵉʳ de chaque mois) — avec les attributs de
    **situation** (FTA, puissance, niveau d'ouverture, segment…) forward-fillés **en SQL**
    sur la timeline d'événements complète. C'est le **substrat** dont dérivent les branches
    abonnement (#378) et énergie (via la *Chronologie des relevés*, #376/#377).

    L'**horizon** reste un *filtre* côté cœur (`date_evenement <= horizon`) : la spine est
    pré-générée jusqu'à une borne généreuse, le cœur filtre (pureté #179 préservée).

    Le loader reste fin (ADR-0019) : `SELECT *`, seul `date_evenement` est harmonisé en
    Europe/Paris (instant préservé) pour un dtype stable quel que soit le fuseau de session.
    Le contrat est porté par `SpineContrat` (validation activée par défaut).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour le mart `spine_contrat`

    Example:
        >>> df = spine_contrat().collect()
        >>> facturation = spine_contrat().filter({"type_fait": "facturation"}).collect()
    """
    from electricore.core.models.spine_contrat import SpineContrat

    config = FluxDescriptor(
        flux_name="SPINE_CONTRAT",
        base_sql="SELECT * FROM flux_enedis.spine_contrat",
        # date_evenement (TIMESTAMPTZ) ressort taguée Europe/Paris via le fuseau de session
        # épinglé (#393, ADR-0042) — plus besoin de déclarer une forme de cast de lecture.
        transform=None,
        validator=SpineContrat,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def chronologie_releves(database_path: str | Path | None = None) -> DuckDBQuery:
    """Crée un DuckDBQuery pour la *Chronologie des relevés* (ADR-0041, #376 ; ADR-0045, #431).

    Projection ÉNERGIE de la spine, assemblée entièrement en dbt : relevés contractuels
    C15 aux événements qui impactent l'énergie + bornes FACTURATION mensuelles appariées
    aux relevés périodiques (R151/R64) au **grain JOUR** (equi-join `(pdl, jour)` qui
    remplace l'asof « nearest 4h » du cœur), dédoublonnées par priorité de source
    (C15 > R64 > R151, ADR-0028) via `QUALIFY`. Grain : 1 ligne par
    `(ref_situation_contractuelle, date_releve, ordre_index)`.

    Depuis ADR-0045 (#431), `chronologie_releves` est une **vue** (star-join) qui ré-attache
    le payload d'index (`index_*`/`nature_index`/`id_calendrier_distributeur`) au mart mince
    `chronologie_releves_situation` depuis `releves` (source de vérité unique, ADR-0029/0038).
    Le loader lit la vue ; le contrat `ChronologieReleves` est inchangé.

    Read fin (ADR-0019) : `SELECT *`, `date_releve` harmonisé Europe/Paris (instant
    préservé). Contrat `ChronologieReleves` (validation activée). Remplace l'assemblage
    interne `_assembler_chronologie` (retiré du chemin énergie en #377).

    Args:
        database_path: Chemin vers la base DuckDB (optionnel)

    Returns:
        DuckDBQuery configuré pour la vue `chronologie_releves`

    Example:
        >>> df = chronologie_releves().collect()
    """
    from electricore.core.models.chronologie_releves import ChronologieReleves

    config = FluxDescriptor(
        flux_name="CHRONOLOGIE_RELEVES",
        base_sql="SELECT * FROM flux_enedis.chronologie_releves",
        # date_releve (TIMESTAMPTZ) ressort taguée Europe/Paris via le fuseau de session
        # épinglé (#393, ADR-0042) — plus besoin de déclarer une forme de cast de lecture.
        transform=None,
        validator=ChronologieReleves,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def dernieres_dates_releves(database_path: str | Path | None = None) -> DuckDBQuery:
    """Dernière date de relevé reçue par source (`flux_R151`, `flux_R64`, `flux_C15`) (#783).

    Agrégée dans DuckDB : le mart `releves` compte des centaines de milliers de lignes.
    R151 y est déjà harmonisé en début de journée (ADR-0003), donc comparable à R64.

    Example:
        >>> dict(dernieres_dates_releves().collect().iter_rows())
    """
    config = FluxDescriptor(
        flux_name="DERNIERES_DATES_RELEVES",
        base_sql="SELECT source, max(date_releve) AS date_releve FROM flux_enedis.releves GROUP BY source",
        transform=None,
        validator=None,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def derniers_releves_contrats(database_path: str | Path | None = None) -> DuckDBQuery:
    """Dernière date de relevé par contrat (`ref_situation_contractuelle`), toutes sources.

    Lu dans le mart mince de la *Chronologie des relevés* : relevés C15 et bornes de
    facturation appariées, sans les bornes sans relevé (`source` nulle). Agrégée dans DuckDB.

    Example:
        >>> dict(derniers_releves_contrats().collect().iter_rows())
    """
    config = FluxDescriptor(
        flux_name="DERNIERS_RELEVES_CONTRATS",
        base_sql=(
            "SELECT ref_situation_contractuelle, max(date_releve) AS date_releve "
            "FROM flux_enedis.chronologie_releves_situation WHERE source IS NOT NULL "
            "GROUP BY ref_situation_contractuelle"
        ),
        transform=None,
        validator=None,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def audit_sequences(database_path: str | Path | None = None) -> DuckDBQuery:
    """Vue d'audit des séquences Enedis (#645), une ligne par anomalie (#788).

    Example:
        >>> audit_sequences().collect().filter(pl.col("type_anomalie") == "trou")
    """
    config = FluxDescriptor(
        flux_name="AUDIT_SEQUENCES",
        base_sql="SELECT * FROM flux_enedis.audit_sequences",
        transform=None,
        validator=None,
    )
    return DuckDBQuery(config=config, database_path=database_path)


def mesures_sans_cadran(database_path: str | Path | None = None) -> DuckDBQuery:
    """Lignes du mart `mesures_par_classe` (ADR-0061) dont la classe n'a pas de cadran (#814).

    Filtrées en SQL : le mart porte toutes les mesures, seules celles-ci intéressent la
    vérification `classe_sans_cadran`, qui applique ses propres règles (côté, valeur).
    """
    config = FluxDescriptor(
        flux_name="MESURES_SANS_CADRAN",
        base_sql="SELECT * FROM flux_enedis.mesures_par_classe WHERE cadran IS NULL",
        transform=None,
        validator=None,
    )
    return DuckDBQuery(config=config, database_path=database_path)
