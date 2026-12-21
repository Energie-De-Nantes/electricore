---
fraicheur: 2026-07-08
---

# Ingestion des flux Enedis (ELT dlt + dbt)

> **La thèse en une phrase : le mouvement ne casse jamais ; la transformation est rejouable.**

![Architecture de l'ingestion](ingestion.png)

*(source éditable : [ingestion.excalidraw](ingestion.excalidraw))*

## Vue d'ensemble

L'ingestion est en deux étages strictement séparés, articulés autour d'un pivot : le **brut**.

```
SFTP Enedis ──(dlt : decrypt AES, unzip, incrémental)──▶ flux_raw.raw_*   (documents JSON intégraux)
                                                              │
                                              (dbt : SQL pur, ~13 s) ──▶ flux_enedis.flux_*   (tables typées)
                                                                              │
                                                                  core/loaders (DuckDBQuery) ──▶ pipelines Polars
```

1. **MOUVEMENT — dlt** (`electricore/ingestion/sources/sftp_enedis_brut.py`)
   La chaîne `sftp | decrypt | unzip` ne connaît **rien** du contenu. Chaque fichier extrait est
   converti en dict générique — `xml_vers_dict` pour le XML (politique « **conteneur = liste** » :
   tout élément à enfants devient un tableau, même unique → les chemins `[0]` sont stables et les
   multiplicités Enedis sont absorbées), `json.loads` pour R64 — puis déposé **intégralement** en
   colonne JSON dans `flux_raw.raw_<flux>`. Clé `file_name` en merge : les re-livraisons Enedis
   (même fichier dans plusieurs zips) sont dédoublonnées par construction. L'incrémental dlt
   (`modification_date`) ne porte que sur le mouvement.

2. **TRANSFORMATION — dbt** (`electricore/ingestion/dbt/models/`)
   Un modèle `staging/stg_<flux>` éclate le document en occurrences (clé `prm_id` / `releve_id` /
   `mesure_id` = fichier + position — le **grain** est l'occurrence, jamais le PDL : un PDL revient
   dans N fichiers). Un modèle `flux/flux_<table>` sélectionne (`WHERE`), pivote les cadrans sur le
   **domaine fermé** (`base, hp, hc, hph, hpb, hch, hcb` — contrat de colonnes stable pour les
   loaders) et type selon les **XSD Enedis** (`dateTime`→TIMESTAMPTZ, `date`→DATE, `integer`→BIGINT,
   `decimal`→DOUBLE). Matérialisation dans `flux_enedis.flux_*`, schéma lu par les loaders core.

### La couche longue des mesures par classe temporelle (ADR-0061)

Enedis livre des **classes temporelles** (liste ouverte : `HPH`, `HPE`, `INCONNU`, `HPSEM`…) ;
ElectriCore facture des **cadrans** (liste fermée de `core/models/cadrans.py`). Pour ne plus jeter
en silence une classe inconnue au pivot, les index passent d'abord par une **couche longue par
flux**, puis le large est un pivot de cette couche. En place pour le R151
([#813](https://github.com/Energie-De-Nantes/electricore/issues/813)), le R64
([#815](https://github.com/Energie-De-Nantes/electricore/issues/815)), le R15
([#816](https://github.com/Energie-De-Nantes/electricore/issues/816)), le C15
([#817](https://github.com/Energie-De-Nantes/electricore/issues/817)) et les énergies R67
([#818](https://github.com/Energie-De-Nantes/electricore/issues/818),
`int_r67__energie_par_classe`, grandeur `energie`) ; le R17
([#820](https://github.com/Energie-De-Nantes/electricore/issues/820)) y entre aussi.

```
stg_r151 ──▶ int_r151__index_par_classe (vue longue : 2 côtés, toutes les classes)
                 │                        └─ left join seed correspondance_classe_cadran
                 ├──▶ flux_r151            (pivot large : côté distributeur, sur les cadrans)
                 └──▶ mesures_par_classe   (mart : dédoublonné, clé unique, test warn)
stg_c15 ──▶ int_c15__index_par_classe (vue longue : avant/après, 2 grilles, 1re publication)
                 ├──▶ flux_c15             (pivot large : côté distributeur, avant_/apres_)
                 └──▶ mesures_par_classe
```

- **Correspondance** : le seed `dbt/seeds/correspondance_classe_cadran.csv` (clé = code de classe
  seul, colonne `source` qui cite le guide) : les codes identiques aux cadrans, plus `HPE` → hpb et
  `HCE` → hcb (guides C12 §5.2, R17 §7.3), et `P` / `Pointe` → pointe (guide C12 §5.2,
  [#819](https://github.com/Energie-De-Nantes/electricore/issues/819)). Ajouter une correspondance = **une ligne sourcée**, sans
  toucher au SQL. Un cadran du seed hors de `CADRANS` fait échouer
  `tests/ingestion/test_cadrans_source_unique.py`.
- **Intermédiaire** `int_r151__index_par_classe` : une ligne par (occurrence × côté × classe), avec
  calendrier, cadran éventuel, grandeur (`index`), unité et valeur. Il porte les règles du flux
  (unité d'en-tête, Wh → kWh entier ; identité de relevé ADR-0028).
- **Intermédiaire** `int_r64__index_par_classe` : même forme, une ligne par (relevé × côté ×
  calendrier × classe), grandeur CONS/EA. Règles du R64 : métadonnées et unité du **premier couple
  CONS/EA**, points d'`iv` 0 ou absent (C1-C4, #760), côté distributeur = `DI00000x` ou libellé
  « distributeur » (calendrier `D` des C1-C4). Il **dédoublonne avant le pivot** : la livraison la
  plus récente d'un relevé gagne **entière**, quelles que soient ses classes. Une re-livraison qui
  n'a que des classes sans cadran (ex. `P` seule) vide donc le relevé de `flux_r64` (index tous
  vides) ; ses valeurs restent dans le mart et le test `warn` les compte (spike #811 §2). Pas de
  mélange de classes entre livraisons. `HPE` / `HCE` (C1-C4) tombent sur hpb / hcb ; `P` reste
  sans cadran jusqu'au cadran pointe.
- **Intermédiaire** `int_r15__index_par_classe` : même forme, côtés distributeur
  (*Id_Calendrier_Distributeur*) et fournisseur (*Id_Calendrier*). Règles du flux : index seuls
  (*Classe_Mesure* 1, *Sens_Mesure* 0), relevés annulés écartés (#753). Le choix de la grille
  (distributeur d'abord, fournisseur en repli au niveau d'ouverture 0) reste au pivot `flux_r15`.
- **Intermédiaire** `int_c15__index_par_classe` : une ligne par (relevé avant/après × côté × classe),
  index du calendrier fournisseur compris (points au niveau 0, #755). Règles du flux : première
  publication (renvois écartés, macro `c15_premiere_publication` partagée avec `flux_c15`),
  Code_Qualification 1/2, soutirage seul ; `releve_id` minté comme `int_releves__c15`.
- **Intermédiaire** `int_r67__energie_par_classe` : une ligne par (occurrence × période × grille ×
  classe), CONS/EA seulement, grille `D` (côté distributeur) et `F` (fournisseur). Wh → kWh par
  `floor` (négatifs préservés). La grille C4 sans code calendrier (`id_calendrier` vide, classes
  HPH/HCH/HPE/HCE/Pointe) y est complète ; `flux_r67` en est le pivot et garde la priorité de
  grille de l'ADR-0047 (règle du flux, pas de la correspondance).
- **Mart** `mesures_par_classe` : clé `(mesure_id, cote, id_calendrier, classe_temporelle)`, où
  `mesure_id` = `releve_id` pour un index, `periode_id` pour une énergie R67 (colonnes `debut` /
  `fin` renseignées) ; chaque flux dédoublonne dans son propre bloc avant
  l'union (R151 et R15 comme dans `releves`, R64 déjà par sa couche longue, C15 : première
  publication, R67 : par (période, grille), la livraison la plus récente). Unicité gardée par
  `assert_mesures_par_classe_cle_unique`. R64, R15, C15 et R67 étant optionnels (M023 à la
  demande), leur bloc n'est unioné que si leur table brute existe ; le runner sélectionne donc le mart
  **sans** `+` (ses ancêtres viennent des `+flux_*`).
- **Pointe, 8ᵉ cadran** : `index_pointe_kwh` / `energie_pointe_kwh` se déplient partout où la
  liste des cadrans se déplie (var `cadrans_releve`, injectée depuis `CADRANS`). Hors synthèse
  hp ← hph + hpb, vide en C5. La classe `P` (R64 C1-C4) et `Pointe` (R67, R17, grille
  distributeur C4) y tombent par le seed de correspondance, comme la puissance souscrite
  `Pointe` du C12 (`puissance_souscrite_pointe_kva`).
- **Signal** : le test `warn` `assert_mesures_par_classe_sans_cadran_distributeur` compte, côté
  distributeur, les valeurs sans cadran par (flux, calendrier, classe). Le côté fournisseur (liste
  ouverte par nature) et les relevés sans aucune valeur distributeur n'y entrent pas. Consulter :

  ```sql
  select flux, id_calendrier, classe_temporelle, count(*) as n_valeurs
  from flux_enedis.mesures_par_classe
  where cote = 'distributeur' and cadran is null and valeur is not null
  group by all;
  ```

  Le même compte (plus le nombre de PDL) remonte en signalement santé `classe_sans_cadran`,
  sujet `flux` ([contrat santé](contrat-sante.md)) : `GET /sante`, `/sante` et la surveillance du
  bot, l'app santé du Kiosque (#814).

Le runner de production est `electricore/ingestion/runner.py` (lancé par l'API `/ingestion/run`, cron VPS) :

```bash
uv run python -m electricore.ingestion test      # smoke : 2 fichiers/flux
uv run python -m electricore.ingestion all       # tout (landing + dbt build)
uv run python -m electricore.ingestion r151 c15  # sélection de flux
uv run python -m electricore.ingestion rebuild   # dbt seul — zéro réseau, ~13 s
uv run python -m electricore.ingestion resync    # re-télécharge tout (brut perdu)
uv run python -m electricore.ingestion all --db /tmp/essai.duckdb   # base jetable
```

## Le filet

Trois étages, tous joués en CI (`--extra dbt` installé par le job test) :

| filet | ce qu'il prouve |
|---|---|
| **golden fixtures réelles** (`tests/fixtures/flux/*.xml`, anonymisées) | la linéarisation d'échantillons réels est figée au record près |
| **golden fixtures XSD** (`*_xsd.xml`, générées des schémas Enedis) | les optionnels et les enums que les échantillons réels n'exercent pas |
| **data tests dbt + contrat de types** (`schema.yml`, `test_dbt_flux_golden`) | not_null sur les colonnes critiques, type DuckDB exact dicté par le XSD |

Les listes fermées du cœur que dbt ne peut pas importer lui sont **injectées** par des vars de
`dbt_project.yml` : `cadrans_releve` (depuis `CADRANS`), `entrees_c15` et `sorties_c15` (depuis
`core/models/evenements_c15.py`, rendues dans un `in (...)` par la macro `liste_sql`). Un test de
parité par var rougit dès qu'elle dérive de son propriétaire Python
(`test_cadrans_source_unique`, `test_codes_c15_source_unique`) ; n'écris jamais ces codes en
littéral dans une requête.

Les golden sont générés **par le chemin de production lui-même** (`generer_golden.py` : landing →
`dbt build` → capture) : tout changement de comportement = diff git des golden, revu en PR.

## Recettes

### Ajouter un champ à un flux

Le champ est **déjà dans le brut** (le landing capture le document intégral). Il suffit de l'exposer :

1. Ajouter la ligne dans le modèle (`ingestion/dbt/models/flux/flux_<table>.sql`) :
   `prm ->> '$.Chemin.Vers.Le.Champ' as mon_champ,` (penser `[0]` pour chaque conteneur traversé) ;
2. `uv run python -m electricore.ingestion rebuild` — **l'historique entier est backfillé**
   (~13 s), zéro re-téléchargement ;
3. Régénérer les golden (`uv run python tests/fixtures/flux/generer_golden.py`), relire le diff,
   committer.

### Le jour où Enedis change un flux (nouvelle version XSD)

**Rien ne casse à l'ingestion** : le brut n'a pas de schéma, les nouveaux documents atterrissent
dès le premier jour. Ensuite, à froid :

1. Récupérer le nouveau XSD (`~/Documents/guides_flux/`) ;
2. **Champ ajouté** → recette ci-dessus. **Champ déplacé/renommé** → le brut contient les deux
   versions mélangées pendant la transition Enedis : `coalesce(nouveau_chemin, ancien_chemin)`
   dans le modèle ;
3. Régénérer la fixture XSD maximale (`uv run python tests/fixtures/flux/generer_fixtures_xsd.py`,
   exige les XSD en local) — elle valide contre le nouveau schéma **par construction** ;
4. `rebuild` + golden + diff en PR.

Garde-fou : un champ critique qui disparaît casse les data tests `not_null` au `dbt build` ;
pour les colonnes non testées, étoffer `schema.yml` au fil de l'eau.

### Ajouter un nouveau flux

1. `flux.yaml` : `file_pattern` (glob SFTP), `format` (xml/json), `file_regex` — c'est tout, le
   mouvement est générique ;
2. `models/sources.yml` : déclarer `raw_<flux>` ;
3. Écrire `staging/stg_<flux>.sql` (éclatement en occurrences) + `flux/flux_<table>.sql`
   (sélection + pivot + types XSD) + entrée `schema.yml` (not_null) ;
4. `MODELES_PAR_RAW` dans `runner.py` ;
5. Fixture anonymisée (`anonymiser.py`) et/ou XSD, golden, spec dans `test_dbt_flux_golden.py`.

### Le flux R17 (index et consommations C2-C4)

`flux_r17` ([#647](https://github.com/Energie-De-Nantes/electricore/issues/647)) linéarise le
R17 (XSD 0132 v1.9.1) au format **long** : une ligne par (relevé, type de mesure, classe
temporelle), copie matérialisée de la couche longue `int_r17__index_par_classe` (convention
ADR-0061 : `releve_id`, `cote`, `id_calendrier` toujours vide, `classe_temporelle`, `cadran` par
le seed). Pas de pivot sur le domaine fermé des cadrans : les classes R17 sont celles du
TURPE HTA/BT>36 (Pointe, HPH, HCH, HPE, HCE, demi-saisons, JA…) et chaque relevé porte
plusieurs types de mesure d'unités distinctes (`EA` kWh, `ER` kVArh, `PA` kW…). Index
(`Index_Precedent`/`Index_Nouveau`, xsd:decimal → DOUBLE) et quantité (xsd:integer →
BIGINT) d'une même classe sont appariés en full join. Restent dans le brut (recette
« ajouter un champ ») : la grille fournisseur (`Donnees_Par_Type_Mesure_Fournisseur`) et la
branche `Index_Phase`. Comme R67, R17 n'entre pas dans `releves`. Loader `r17()`,
endpoint `/flux/r17`.

Dans le mart `mesures_par_classe` (`flux = 'R17'`), le R17 apporte l'**index nouveau de
l'énergie active** (`EA`, kWh entiers par floor) à la fin de période, sans ajustement de date
(convention de borne non documentée). Règle du flux, dans son bloc du mart : une publication
`ANNULE` est écartée, le `RECTIFICATIF` fait foi, puis la livraison la plus récente. La table brute
`raw_r17` étant optionnelle, le bloc R17 n'est unioné que si elle existe (même motif que R64, R15,
C15 et R67) : le mart se construit sans R17.

### Le flux C12 (description contractuelle C2-C4)

`flux_c12` (ADR-0051, [#758](https://github.com/Energie-De-Nantes/electricore/issues/758)) :
une ligne par (PRM, bloc *Type_Evenement*, *Situation_Contractuelle*), avec les quatre
booléens de type de bloc (`type_contractuel`, `type_comptage`, `type_reseau`,
`type_administratif`, guide C12 §3.2) et les puissances souscrites pivotées par le seed de
correspondance (dont `puissance_souscrite_pointe_kva`). Règle du flux : Enedis reprend parfois
le dernier bloc d'un PRM, à l'identique, comme premier bloc du fichier du lendemain. Une
situation **strictement identique** (même PRM, même bloc brut, même situation brute) n'est
gardée qu'une fois, **première publication** (comme les renvois du C15). La clé est le JSON brut
et non les colonnes exposées : un écart dans un champ non extrait (adresse) garde les deux
lignes, aucune vraie modification n'est perdue. Les blocs postérieurs qui répètent la même
situation tarifaire (modification administrative, `type_administratif` seul vrai) sont gardés ;
le consommateur filtre sur `type_contractuel` s'il ne veut que les changements tarifaires.

### Le flux JSON à la demande R67 (« mesures facturantes »)

Le **R67** n'est pas un flux du quotidien : Enedis le publie **à la demande** (prestation
**M023**, ponctuelle), JSON zippé sur le **même répertoire SFTP que R64**
(`R63_R64_R65_R66_R67_C68/`). Sa raison d'être : **amorcer (cold-start) la provision** d'un
mensualisé dès le premier mois, avant qu'EDN ait accumulé ~12 mois de relevés propres
(brique de [#191](https://github.com/Energie-De-Nantes/electricore/issues/191), sous-tâche
[#214](https://github.com/Energie-De-Nantes/electricore/issues/214)).

**Spécificité — énergie par période, hors `releves`.** Contrairement à un *relevé d'index*
(R64/R151/R15/C15 : un **cumul à un instant**, l'énergie se calcule en différenciant deux
index), R67 porte de l'**énergie de consommation déjà différenciée par le distributeur, sur
une période `[debut, fin)`** et par cadran. C'est un **asset parallèle** : il réutilise la
plomberie JSON de R64 (landing → `stg_r67` → `flux_r67`) mais **n'est jamais unioné** dans
les marts de relevés (`releves`/`chronologie_releves`) — l'y verser ferait calculer une
« énergie d'énergie » et casserait le grain/la priorité des relevés. Modèle figé en
[ADR-0047](adr/0047-flux-r67-energie-par-periode-distributeur-hors-releves.md) ; glossaire
*Mesures facturantes (R67)* dans [`electricore/ingestion/CONTEXT.md`](https://github.com/Energie-De-Nantes/electricore/blob/main/electricore/ingestion/CONTEXT.md).

Le modèle `flux_r67` (wide, 1 ligne par `(pdl, debut, fin)`) : union de tous les
`contexte[]` (les motifs partitionnent le temps sans recouvrement) ; **coalesce d'une
grille par période** (priorité `D/DI000003 ≻ D/DI000001 ≻ D sans calendrier (C4) ≻ F`, repli
`F` forcé quand le distributeur manque — non-Linky — ou est dégénéré) ; pivot
`energie_<cadran>_kwh` depuis la couche longue `int_r67__energie_par_classe` (l'été C4
*HPE*/*HCE* tombe en hpb/hcb ; toutes les classes restent dans `mesures_par_classe`) ; Wh→kWh
par `floor` ; **négatifs préservés** (la régularisation `codeNature=C` est une révision
physique, parfois négative) ; bornes `debut`/`fin` en jour civil `DATE` ; clé propre
`periode_id`. Requêtable via le loader `r67()` (jamais via `releves()`).

**Demander un R67 (procédure portail M023).** L'automatisation de la demande est hors scope
([#216](https://github.com/Energie-De-Nantes/electricore/issues/216) wontfix) — la demande
se fait à la main sur le **portail SGE** :

1. Se connecter au portail SGE (espace fournisseur titulaire) ;
2. Ouvrir une **prestation M023** (« Historique des mesures de consommation facturées ») sur
   le PDL visé — réservé au **fournisseur titulaire actif** ; la profondeur restituée est
   `max(aujourd'hui − 36 mois, dernière mise en service)` ;
3. Le R67 (JSON zippé) est déposé sur le SFTP dans `…/R63_R64_R65_R66_R67_C68/` ;
4. Le pull SFTP de routine le landé (`raw_r67`) ; `flux_r67` se construit au prochain
   `dbt build` (ou `uv run python -m electricore.ingestion rebuild`). Aucune action
   supplémentaire : le glob `*_R67_*.zip` et `MODELES_PAR_RAW` font le reste.

À savoir avant un changement d'échelle : sur un **CFNE** (même foyer, MES ancienne) le R67
remonte *avant* l'entrée chez le fournisseur → sert l'amorçage ; sur un **MES/PMES** (nouvel
occupant) il est coupé à l'entrée → sans valeur (mur occupant RGPD). La voie M023 batch est
recevable **aussi** pour les non-communicants, mais le contenu y est grossier (BASE,
bimestriel, estimé).

### Audit de séquences (complétude des flux)

Le mart `audit_sequences` ([#645](https://github.com/Energie-De-Nantes/electricore/issues/645),
PRD [#644](https://github.com/Energie-De-Nantes/electricore/issues/644)) répond à une seule
question : *a-t-on manqué une archive Enedis ?* Le *numéro de séquence* porté par le nom de
chaque zip est le seul témoin qu'Enedis fournit — glossaire complet (numéro/clé de séquence,
trou, compteur intra-zip) dans
[`electricore/ingestion/CONTEXT.md`](https://github.com/Energie-De-Nantes/electricore/blob/main/electricore/ingestion/CONTEXT.md)
§ Complétude des flux.

**Consultation** — une ligne par anomalie, jamais 0 ligne sur un historique non-vide (la
queue est toujours signalée) :

```sql
select * from flux_enedis.audit_sequences order by flux, type_anomalie;
```

Colonnes : `flux`, `cle_sequence` (nullable), `type_anomalie` (`trou` /
`queue_inverifiable` / `nom_non_reconnu` / `intra_zip_incomplet`), `seq_ou_plage` (numéro,
plage `"00003-00005"`, nom de zip, ou décompte `"<zip> (2/3)"`).

**Où vivent les règles.** Toute la nomenclature (regexp par flux, clé de séquence,
découpage en segments, trous, queue) vit dans **une seule macro**,
`macros/audit_sequences.sql` — brique commune destinée à être réutilisée telle quelle par
le relais de flux ([#646](https://github.com/Energie-De-Nantes/electricore/issues/646), import
dbt package local). Le mart ingestion l'appelle sur l'union des tables brutes du landing, et
y ajoute son propre volet : le **contrôle intra-zip rétrospectif** (chaque zip atterri a-t-il
un XML en base pour chaque rang 1..Y de son compteur `_XXXXX_YYYYY` ?) — spécifique à
l'ingestion (le relais ne dézippe rien en base), donc hors macro.

**Sélection runner.** Comme les marts périodiques (`releves`/`chronologie_releves`),
`construire_dbt()` n'ajoute `+audit_sequences` que si **toutes** ses tables brutes sources
(C15, R15, F12, F15, R151, C12, X12/X13) sont présentes — sinon dbt échoue sur une source
absente (landing partiel, smoke `max_files`). `raw_r17` est **optionnelle** (un fournisseur
sans PRM C2-C4 n'en reçoit jamais) : le mart ne l'unione que si elle existe
(`adapter.get_relation` à l'exécution), sans bloquer la construction.

**Limites à connaître avant d'agir sur une ligne :**

- **R64/R67 hors champ.** Publications ponctuelles (à la demande M023) — leur séquence
  repart de `00001` à chaque demande (incrémentée par fichier d'une même demande), sans
  continuité d'une demande à l'autre. Ne pas les
  chercher dans la vue, ne pas s'étonner de leur absence.
- **`trou` = « à vérifier », pas certain.** Un trou signale qu'Enedis a annoncé un numéro
  jamais atterri. Un numéro est **reçu** s'il est vu dans le nom d'un zip **ou** dans le
  nom d'un XML atterri (`file_name` : `…_<seq>_FA.xml`, `…_<seq>_FL_XXXXX_YYYYY.xml`,
  `…_<seq>_XXXXX_YYYYY.xml` — [#649](https://github.com/Energie-De-Nantes/electricore/issues/649)).
  Le faux trou de **re-livraison** (même XML re-livré dans un zip au nom tronqué, le merge
  dlt sur `file_name` garde ce dernier `_source_zip`) est donc **éteint pour les flux XML**
  (C15, R15, C12, X12/X13, F12, F15) ; le zip tronqué reste un `nom_non_reconnu` (son juste
  statut). Il ne subsiste qu'en théorie, pour un zip re-livré dont **aucun** XML ne porte
  la séquence. Un témoin XML sans horodate (zip tronqué) hérite de celle du numéro voisin
  de sa clé : il ne casse ni les segments ni la queue. Le relais (#646) appelle la macro
  sans ce second témoin (il n'a que des noms de zips, pas de merge). Vérifier sur le SFTP
  / auprès d'Enedis avant d'escalader.
- **`queue_inverifiable` n'est jamais un feu vert — mais n'est pas une anomalie.** Le
  dernier numéro observé d'une clé n'est jamais requalifié en « sain » — un trou n'est
  constatable qu'*entre* deux numéros. La queue est l'état permanent de toute séquence
  ouverte : elle reste dans la vue (consultation « jusqu'où ai-je vérifié ? ») mais est
  exclue du data test `warn` — un fichier perdu en queue se déclarera de lui-même comme
  trou encadré à l'arrivée du numéro suivant.
- **R17 : clé destinataire×contrat, table optionnelle.** La règle `R17` du dict `regles`
  de la macro (`5c71d64`) a une clé **destinataire×contrat** (pas « contrat seul comme
  C12 »), nomenclature `ENEDIS_R17_<EIC>_<contrat>_NNNNN_<horodate>` sans segment DIR,
  **constatée sur les dépôts Enargia 2023→2026** et non déduite du guide. Depuis
  [#647](https://github.com/Energie-De-Nantes/electricore/issues/647), `raw_r17` est
  unionée dans le mart dès qu'elle existe (contrôle intra-zip compris). L'ingestion étant
  sans filtre de date, la couverture est rétroactive sur tout ce que le SFTP retient.
- **Data test `warn`, jamais bloquant, discriminant.** `aucune_anomalie` (0 anomalie
  *actionnable* attendue : `trou`, `nom_non_reconnu`, `intra_zip_incomplet` — queues
  exclues) tourne en `severity: warn` à chaque `dbt build` — silencieux sur base saine,
  il trace les vraies anomalies dans la sortie du job sans jamais le faire échouer
  (l'ingestion reste verte sur une base réelle qui a ses trous historiques connus).

### Les quatre pièges DuckDB (appris sur données réelles, encodés dans les modèles)

1. **Pushdown sous unnest** : un `WHERE` sur un chemin JSON d'un élément unnesté peut être poussé
   sous l'unnest et casté contre le mauvais objet → **extraire en colonnes nommées dans un CTE,
   filtrer dans le suivant** (cf. `flux_c15.sql`).
2. **PIVOT dynamique** : ne crée que les colonnes rencontrées dans le corpus → binder error aval
   sur les absentes → **agrégation conditionnelle sur le domaine fermé des cadrans**.
3. **Cast struct strict** : `CAST(json AS STRUCT(...))` casse sur toute clé inattendue/absente
   (4 formes de `classeTemporelle` observées sur le corpus R64 réel) → **accès JSON tolérant**
   (`->>` / `unnest(cast(... as json[]))`).
4. **Mémoire JSON par vecteur** : chaque fonction JSON est évaluée sur un vecteur entier (≤ 2 048
   documents, ~10 × le texte chacun en mémoire), indépendamment de `memory_limit`. `threads` ne
   multiplie que le nombre de vecteurs en vol → **lire la source brute par partitions au scan
   du staging, et unnest en SELECT** (cf. macro `scan_par_partitions`, `flux_f15_detail.sql`).
   `flux_f12_detail` n'est pas encore aligné (#731).

## Décisions et histoire

- [ADR-0020](adr/0020-linearisation-en-dbt.md) — la linéarisation vit en dbt (prototype, fork α).
- [ADR-0047](adr/0047-flux-r67-energie-par-periode-distributeur-hors-releves.md) — R67
  (« mesures facturantes ») : énergie par période, asset parallèle, **hors** union `releves`
  (cf. recette « flux JSON à la demande R67 » ci-dessus).
- [ADR-0021](adr/0021-bascule-production-dbt.md) — bascule production actée : parité totale
  legacy/dbt prouvée 3× (golden, 4 400 XML du cache local, corpus SFTP complet ~700 k lignes),
  5 défauts du legacy corrigés en route (grain PDL, index/conso R15 ~75 % faux, chimères
  multi-relevés, double-comptage des re-livraisons F15, gagnant R64 arbitraire).
- Conventions de dates : [conventions-dates-enedis.md](conventions-dates-enedis.md) — R151
  J → J+1 posée au **boundary d'ingestion**, dans le modèle dbt `flux_r151` lui-même
  ([ADR-0042](adr/0042-convention-date-instant-jour-civil-boundary-flux.md), révise
  l'amendement #294 d'[ADR-0003](adr/0003-r151-date-harmonisation.md)) : l'endpoint
  `/flux/r151` sert directement l'instant J+1 harmonisé, plus la date nue ; le mart
  `releves` ne fait que la consommer en passthrough.
