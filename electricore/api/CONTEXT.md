# Contexte — api (service REST)

Vocabulaire spécifique au service REST qui expose `core` et l'orchestration de l'`ingestion`. Hub central de l'architecture — voir [ADR-0009](../../docs/adr/0009-architecture-api-centrique.md).

## API

**API** :
Service REST FastAPI ([electricore/api/](.)) exposant les flux Enedis bruts (`/flux/*`), les relevés canoniques (`/releves`, cf. *Endpoint relevés canoniques*), les déclenchements d'ingestion (`/ingestion/*`), les calculs de taxes (`/taxes/*`), les exports de facturation et vérifications pré-facturation (`/facturation/*`, dont `/facturation/check/odoo.xlsx`), la déclaration CTA sans Odoo (`/taxes/cta/declaration.*`, cf. *Déclaration CTA*), la lecture des méta-périodes mensuelles (`/facturation/meta-periodes`, cf. *Endpoint méta-périodes*) et le pull-tout des prestations F15 à refacturer (`/facturation/prestations`, cf. *Endpoint prestations*).

**Endpoint méta-périodes** :
`GET /facturation/meta-periodes` — endpoint de lecture par lequel un ERP **tire** les *méta-périodes mensuelles* d'electricore (Odoo construit ses `souscription.periode` à partir de ce flux). JSON enveloppé (`mois` / `contract_version` / `filters` / `pagination` / `data`), ERP-agnostique (zéro `integrations/odoo`, [ADR-0027](../../docs/adr/0027-endpoint-lecture-meta-periodes-odoo-tire.md)). Contrat figé : [docs/contrat-meta-periodes.md](../../docs/contrat-meta-periodes.md). Distinct des autres `/facturation/*` qui, eux, lisent Odoo. Charge utile **non valorisée aux prix fournisseur** : quantités physiques + montants réseau (TURPE, CTA) + *taux* accise.

**Endpoint relevés canoniques** :
`GET /releves` (+ `.arrow`, `.xlsx`, `/info`) — lecture HTTP du *modèle de relevés canonique* (mart dbt `releves`, [ADR-0029](../../docs/adr/0029-modele-releves-canonique-dbt-assemble-coeur-arbitre.md)), consommé par les notebooks distants via `ElectricoreClient.releves()`. Délibérément **hors** `/flux/*`, qui reste réservé aux **flux Enedis bruts** : `releves` est un modèle dérivé (union arbitrée C15/R64/R151), pas un flux. Adossé au loader `releves()` (pas au registre `FLUX_DESCRIPTORS`). Filtrable par PDL, *source* (`flux_R151`/`R64`/`C15`) et fenêtre de dates. Première occupante de la *couche mart* exposée ; une catégorie `/canonique/*` n'est introduite que si un second modèle dérivé est exposé (cf. [ADR-0032](../../docs/adr/0032-modeles-marts-hors-flux-namespace.md)).
_Éviter_ : `/flux/releves` (range un mart sous le namespace flux brut), `/marts/*` (jargon entrepôt, pas vocabulaire métier), `/enriched/*` (collision avec *historique enrichi*).

**Flux vs Extraction** :
Un **flux** Enedis (F15, R15, C15…) est ce qu'on *ingère* (clé de `flux.yaml`, cf. *Flux connu* dans [ingestion/CONTEXT.md](../ingestion/CONTEXT.md)). Une **extraction** est *une* des N tables tirées d'un flux — c'est l'unité qu'on **interroge et exporte** (`f15_detail`, `r15`, `r15_acc`) : clé du registre `FLUX_DESCRIPTORS`, nom du modèle dbt, entrée du menu bot, segment de `/flux/{extraction}`. La relation est **1 flux → 1..N extractions** : F15 porte plusieurs *niveaux* sur la même donnée — `f15` (factures **agrégées**, destinées à l'injection Odoo) et `f15_detail` (leur **détail**) ; R15 porte plusieurs *lectures* — `r15` (index distributeur) et `r15_acc` (énergies d'autoconsommation). `FluxDescriptor.flux_name` porte le flux parent, distinct de la clé (deux extractions partagent un flux : `r15`/`r15_acc` ont toutes deux `flux_name="R15"`). Chaque extraction n'entre au registre **qu'avec** son modèle dbt (invariant `test_chaque_descriptor_pointe_un_modele_dbt_existant`) : `f15` (agrégat) est une extraction **future**, absente tant que `flux_f15` n'est pas matérialisé — d'où l'interdit de faire pointer la clé `f15` vers `flux_f15_detail` (squat du nom réservé à l'agrégat). Supposer 1 flux = 1 extraction est la faute qui casse un clic de menu (le menu offre l'extraction `f15_detail`, le registre ne connaît que le flux `f15`). L'invariant *nom affiché = nom exportable* (`list_tables()` == clés du registre) est gardé par `tests/architecture/test_parite_flux.py` ([ADR-0053](../../docs/adr/0053-parite-sites-declaration-flux-connu.md)).

**Calculateur turpe-variable** :
`POST /facturation/turpe-variable` — calculateur **sans état** où Odoo POST l'assiette (énergies par cadran + FTA + `debut`) et electricore renvoie le **montant** € (et non le taux : l'assiette arrive dans la requête, [ADR-0030](../../docs/adr/0030-calculateur-turpe-variable-odoo-fournit-assiette.md)). Lot + `id` opaque ré-émis, **succès partiel** par ligne (montant xor motif d'erreur), 7 cadrans passés et arbitrage par les zéros de la règle FTA (invariant sous test, #252). JSON enveloppé (`contract_version` / `results`), ERP-agnostique (zéro `integrations/odoo`). Contrat figé : [docs/contrat-turpe-variable.md](../../docs/contrat-turpe-variable.md). Complément du feed `GET /facturation/meta-periodes` (recalcule le TURPE variable depuis une énergie que seul Odoo possède — saisie manuelle).

**Endpoint legacy** :
Endpoint qui lit le vieil Odoo en XML-RPC, tag OpenAPI `legacy` ([#584](https://github.com/Energie-De-Nantes/electricore/issues/584)). Chemin de production du cycle actuel notebook→Odoo, humain dans la boucle — disparaît quand l'ERP tirera ses données ([ADR-0027](../../docs/adr/0027-endpoint-lecture-meta-periodes-odoo-tire.md)). Regroupe les 12 endpoints `/facturation/{rapport,detail,documents,check/odoo}*` et `/taxes/{accise,cta}/*` déclarés `binary_endpoint(requires_odoo=True)`, plus `/facturation/check/odoo` (garde `is_odoo_configured` inline, même statut). Distinct du **socle durable** — flux, relevés, ingestion, registre de taux, affaires, provision — qui, lui, survit à la bascule ERP-tire.

**Résolution RSC** :
`POST /facturation/rsc` — résolution **sans état** où Odoo POST un lot d'`id_Affaire` et electricore renvoie le `ref_situation_contractuelle` correspondant, par **recoupement X12 ⨝ C15** (#282, souscriptions_odoo #5). Match **exact** sur l'`id_affaire` que portent les événements C15 (= l'`Id_Affaire` de l'affaire X12, cf. [core/CONTEXT.md](../core/CONTEXT.md)), lu sur le `flux_c15` natif (pas le mart `spine_contrat` forward-fillé) ; X12 (`flux_affaires`) sert au **recoupement d'existence** (distingue *affaire connue sans RSC* d'*affaire inconnue*). Lot + `id_affaire` opaque ré-émis, **succès partiel** par entrée (RSC xor motif d'erreur). JSON enveloppé (`contract_version` / `results`), ERP-agnostique (zéro `integrations/odoo`). Contrat figé : [docs/contrat-rsc.md](../../docs/contrat-rsc.md). Aucune heuristique temporelle (le notebook `injection_rsc` n'asof-joint par PDL que faute d'`Id_Affaire` sur les `sale.order` legacy).

**Endpoint état Enedis** :
`POST /perimetre/etat-enedis` — l'ERP envoie toutes ses RSC et **recopie** leur *état Enedis* (cf. [core/CONTEXT.md](../core/CONTEXT.md)), avec les *points sans contrat* et l'état du dernier mois révolu ([ADR-0059](../../docs/adr/0059-etat-enedis-recopie-par-l-erp.md)). Rien n'est comparé ni mémorisé. Base incomplète ou ingestion en cours → 503 typé, jamais un état partiel. Contrat : [docs/contrat-etat-enedis.md](../../docs/contrat-etat-enedis.md).
_Éviter_ : contrôle, vérification (l'endpoint rend un état, il ne juge pas).

**Endpoint santé** :
`GET /sante` — rend les *signalements* du mois (cf. section *Santé* de [core/CONTEXT.md](../core/CONTEXT.md), [ADR-0060](../../docs/adr/0060-signalements-faits-sans-gravite-ni-memoire.md)) : le service joue la liste des *vérifications*, rien n'est mémorisé. Filtres par type de sujet, code et mois (défaut : dernier mois disponible). Liste vide = rien à signaler. Hors tag `legacy`, sans Odoo.

**Endpoint prestations** :
`GET /facturation/prestations` — pull-tout **sans état** des lignes F15 `unite='UNITE'` (prestations et indemnités ponctuelles), la file « à refacturer » qu'Odoo tire (souscriptions_odoo#37). ERP-agnostique (zéro `integrations/odoo`). Pas de fenêtre temporelle ni de pagination (volume faible) : la dédup vit chez le consommateur, par `reference` — une **référence de contenu electricore** (sha256 tronqué du contenu canonique de la ligne construit en Python pur, pas une référence Enedis : le F15 n'a aucun identifiant de ligne). Réponse en JSONL streamé (ADR-0043), modèle `PrestationF15` single-sourcé dans `electricore_client`. Contrat figé : [docs/contrat-prestations.md](../../docs/contrat-prestations.md) (assiette, exclusions, fusion forcée par l'idempotence, preuve `Num_Sequence` inutilisable, limite de collision même-PDL/même-jour).

**Déclaration CTA** :
`GET /taxes/cta/declaration.{arrow,xlsx}` — la CTA à déclarer sur le **parc Enedis entier**, **sans Odoo** : successeur des `/taxes/cta/*` *legacy* (restreints aux PDL connus d'Odoo), qui restent inchangés à côté ([ADR-0058](../../docs/adr/0058-declaration-taxe-nouvelle-architecture.md)). **Un service, deux représentations** : l'Arrow est le cœur (grain RSC × mois — assiette `turpe_fixe_eur` recalculée par electricore, `taux_cta_pct`, `cta_eur`, `trimestre`), le xlsx l'habille (Résumé / Par taux / Détail). **Sans état** : recalcul à chaque requête ; deux **empreintes** (`source_hash` par ligne, `empreinte_trimestre` par trimestre, contrat versionné `version_empreinte`) permettent de repérer une dérive après déclaration. `trimestre` explicite **non terminé** → 422 `precondition` ; sans filtre → trimestres terminés uniquement. Tag `taxes`, ERP-agnostique (zéro `integrations/odoo`).

**Contrat figé (`X-Contract-Version`)** :
Garde de version portée par les seuls endpoints facturiste **typés** (JSON/JSONL enveloppé : méta-périodes, chronologie, turpe-variable, RSC, provision, prestations), où un client pydantic `extra="ignore"` masquerait silencieusement un champ disparu. Les endpoints **Arrow** (`*.arrow`) n'en portent **pas, par choix** : ce sont des passe-plats dont le schéma voyage avec la donnée (Arrow IPC auto-décrit) — un `except ContractVersionError` sur un appel Arrow du client est donc du code défensif dormant, pas un bug.
_Éviter_ : ajouter la garde aux `*.arrow` « pour cohérence » (slice serveur + client + release PyPI sans champ à protéger).

**Contrat de wire interne** :
Modèle pydantic de [models.py](models.py) (`IngestionJobResponse`, `MillesimeResponse`, `PeremptionResponse`…) qui décrit la réponse d'un endpoint consommé par le **seul bot**. Le serveur le produit et l'enforce (`response_model`) ; le bot, qui tourne dans le processus de l'API ([ADR-0025](../../docs/adr/0025-registre-runtime-pydantic-settings.md)), importe **la même classe** et parse au travers (`client.get_jobs() -> list[IngestionJobResponse]`). Une seule déclaration, partagée in-process : un renommage de champ casse au build, pas dans le chat (PRD [#552](https://github.com/Energie-De-Nantes/electricore/issues/552)). C'est l'interface que le bot traverse, pas l'intérieur de l'API : `api.models` est toléré par le garde-fou `tests/architecture/test_bot_topology.py`, `api.services`/`api.routers` restent interdits.
_Éviter_ : promouvoir ces modèles vers `electricore_client` « pour une source unique » (aucun consommateur externe ne justifie de publier un contrat opérationnel sur PyPI).

**Contrat publié** :
Modèle pydantic du paquet `electricore_client` (`PrestationF15`, `RapportProvision`…) : le contrat **externe** d'un endpoint consommé hors du dépôt (la facturiste, ses notebooks), versionné et publié sur PyPI ([ADR-0043](../../docs/adr/0043-electricore-client-paquet-separe.md)). Pour un endpoint **bi-consommateur** (provision : bot et facturiste), la cible (tranche B du PRD #552) est que le serveur enforce ce modèle-là et que le bot parse au travers du même.

**Règle de frontière (contrats)** :
*Le modèle vit là où vit son consommateur le plus externe.* Endpoint bot-only → *contrat de wire interne* (`api.models`) ; endpoint déjà consommé hors du dépôt → *contrat publié* (`electricore_client`). Jamais trois déclarations du même wire.

**Endpoint sécurisé** :
Endpoint nécessitant la clé `X-API-Key` (header) ou `?api_key=` (query). Tous les endpoints sont sécurisés sauf `/`, `/health`, `/docs`, `/redoc`.

**`/health`** :
Endpoint public qui retourne l'état de l'API, de la base DuckDB (accessible, dernière écriture, comptes par table) et du bot. Utilisé pour les checks de déploiement et le monitoring externe.

**Service** :
Module de [services/](services/) qui contient la logique d'un endpoint (ex : `duckdb_service.py` pour les requêtes flux, `facturation_service.py` pour la réconciliation Odoo↔Enedis). Permet de séparer la couche HTTP de la logique d'accès aux données.
