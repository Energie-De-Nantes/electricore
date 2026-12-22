# Spike — cadrans en format long à l'entrée

> Spike du 2026-12-19, sur une copie de la base de production EDN reconstituée depuis la sauvegarde du 19/12/2026 07:00. Script : [`spike_cadrans_long.py`](https://github.com/Energie-De-Nantes/electricore/blob/5f1de2e/docs/spikes/cadrans-long/spike_cadrans_long.py) ; SQL de la table longue : [`releves_cadrans_long.sql`](https://github.com/Energie-De-Nantes/electricore/blob/5f1de2e/docs/spikes/cadrans-long/releves_cadrans_long.sql) (retirés du dépôt, liens vers l'historique git).
>
> Uniquement des agrégats : comptes, codes de calendrier et de classe, dates. Aucun PDL, RSC ni numéro d'affaire.
>
> Le spike mesure, il ne tranche pas. Les choix sont listés en §5 pour le grill.

## Synthèse

- **Équivalence : 0 écart.** Repivoter la table longue avec les 7 cadrans redonne exactement les colonnes `index_*_kwh` de `flux_r151`, `flux_r15`, `flux_c15` (avant/après) et `flux_r64` construites par le code de main (`EXCEPT ALL` dans les deux sens, 0 ligne de chaque côté, sur 422 563 / 26 639 / 2 884 / 207 947 lignes).
- **Le domaine fermé des 7 cadrans coûte peu sur R151/R15/C15** : seulement les classes `INCONNU` (calendrier `DN999999`, R151, 46 relevés, 14 PDL) et `THN` (`DN999999`, R15 et C15, 2 relevés chacun, 1 PDL). Dans tous ces cas, le relevé ressort **entièrement vide** au pivot.
- **Côté C1-C4 (R64), la perte ne vient pas d'abord du domaine fermé.** Les relevés C1-C4 (calendrier `D`, types `RC`/`LC`/`RM`, 8 PDL, 7 852 relevés) ont des points **sans `iv`**. Or `flux_r64` exige `iv = '0'` : **100 % de ces relevés sont jetés, y compris leurs classes canoniques** (HP, HC, HPH, HCH). Ouvrir le domaine sans toucher à ce filtre ne récupérerait rien. Les classes hors domaine (P, HPE, HCE) pèsent 54 à 74 % de la somme des index pour les 3 PDL à saisons et 1 à 4 % pour les 5 PDL HP/HC + P.
- **R67 C4 : la moitié de l'énergie disparaît.** 8 PDL ont une grille distributeur sans code calendrier, en HPH/HCH/HPE/HCE/Pointe. `flux_r67` garde la grille mais en jette HPE, HCE et Pointe : 50 % de l'énergie au global, **100 % d'avril à septembre** (l'énergie d'été est entièrement en HPE/HCE).
- **Coût** : la table longue étroite, à contenu égal (7 cadrans), prend environ **2 fois** la place du large (26 contre 13,4 Mo). Élargir le large de 9 colonnes quasi vides ne coûte **rien de mesurable** (13,4 Mo). La table longue complète, tout gardé, prend 112 Mo. Tout cela reste petit à côté de la base entière (1 031 Mo, dominée par le JSON brut). Le « ça prend de la place » ne tient pas, ni pour le large creux ni pour le long.
- **Surface** : avec la variante « long à l'entrée, large pour la facturation », rien ne bouge en aval de `flux_*` (core, API, client, bot, empreintes). Avec la variante « tout en long », une trentaine de fichiers de code et une cinquantaine de fichiers de tests bougeraient, dont le contrat public du client.

## Méthode

1. `dbt run` des 5 modèles `flux_r151`, `flux_r64`, `flux_r15`, `flux_c15`, `flux_r67`, avec le code de main (commit `8088667`), sur la copie de la base : 14,4 s (R151 7,9 s ; R64 4,8 s ; R15 1,2 s ; C15 0,45 s ; R67 0,06 s ; 1 thread).
2. Construction de la table longue `releves_cadrans_long` dans une base de travail séparée. La base source est ouverte en lecture seule. Le SQL lit les vues de staging dbt. Le grain est **une ligne par (occurrence × côté × calendrier × classe)**, et par point/date pour R64 et R67. Aucun filtre : côté distributeur et côté fournisseur, toutes les classes de mesure, tous les sens, toutes les grandeurs R64/R67, tous les `iv`. Colonnes : `flux, occurrence_id, pdl, date_releve, qualif` (Code_Qualification C15, ou typeReleve R64), `cote, id_calendrier, classe_temporelle, code_cadran` (R64), `cadran_canonique` (minuscule si dans `CADRANS`, NULL sinon), `classe_mesure, sens_mesure, grandeur, iv_point, unite, valeur`. Le côté R64 suit la règle de `flux_r64` (`DI00000x` ou libellé contenant « distributeur ») ; le côté R67 suit `codeGrille = 'D'`.
3. Les filtres actuels des `flux_*` autres que le domaine des cadrans sont ré-appliqués sous forme d'un booléen `filtres_ok` : côté distributeur ; pour R15/C15, `Classe_Mesure = 1` et `Sens_Mesure = 0` ; pour C15, Code_Qualification 1/2 ; pour R64, CONS/EA, classe présente et `iv = '0'` ; pour R67, CONS/EA. La perte « domaine fermé » se lit sur `filtres_ok and cadran_canonique is null`.
4. Pour l'équivalence, le pivot est rejoué depuis la table longue, avec les mêmes règles que chaque modèle : conversion Wh → kWh par `// 1000` (R151 avec l'unité d'en-tête, R64 avec l'unité du premier couple CONS/EA), et dédoublonnage (`qualify`) de C15 (première publication) et de R64 (livraison la plus récente). La comparaison se fait par `EXCEPT ALL` dans les deux sens sur les lignes où au moins un index est non nul.
5. Pour les tailles : chaque variante est copiée dans une base DuckDB isolée puis checkpointée. On mesure la taille du fichier moins celle d'une base vide (précision d'environ ±1 Mo).

Temps d'exécution du script complet : environ 45 s.

## 1. Inventaire des classes

### 1a. Côté distributeur (relevés d'index et R67 en CONS/EA)

| Flux | Calendrier | Classes | Filtres actuels | Valeurs | Relevés | PDL | Sort aujourd'hui |
|---|---|---|---|---:|---:|---:|---|
| R151 | DI000001 | BASE | ok | 180 | 180 | 7 | gardé |
| R151 | DI000002 | HP, HC | ok | 2 × 438 | 438 | 5 | gardé |
| R151 | DI000003 | HPH, HCH, HPB, HCB | ok | 4 × 421 945 | 421 945 | 1 027 | gardé |
| R151 | **DN999999** | **INCONNU** | ok | 46 | 46 | 14 | **jeté (domaine)**, relevé vidé |
| R15 | DI000001/2/3 | BASE / HP, HC / 4 cadrans | ok (CM=1, SM=0) | 101 239 | 26 639 | ~1 794 | gardé |
| R15 | DI000001/2/3 | idem, Classe_Mesure 2, 3 ou 4 | écarté (CM≠1) | 92 591 | — | ~1 794 | écarté par conception |
| R15 | **DN999999** | **THN** | ok | 2 | 2 | 1 | **jeté (domaine)**, relevé vidé |
| C15 | DI000001/2/3 | BASE / HP, HC / 4 cadrans | ok | 12 337 | — | ~1 794 | gardé |
| C15 | **DN999999** | **THN** | ok | 2 | 2 | 1 | **jeté (domaine)**, relevé vidé |
| R64 | DI000001/2/3 | BASE / HP, HC / 4 cadrans | ok (iv=0) | 1 077 708 | 288 428 | 1 728 | gardé |
| R64 | DI000003 | 4 cadrans, iv=8 | écarté (iv≠0) | 16 | 4 | 4 | écarté par conception |
| R64 | **D** (C1-C4) | HP, HC, **P** (5 PDL) ; HPH, HCH, **HPE, HCE, P** (3 PDL) | **écarté (iv absent)** | 28 299 | 7 852 | 8 | **tout jeté** |
| R64 | **D** | aucune classe (registres `IDX_EAS_D1…D4` seuls, type AS) | écarté (classe absente) | 6 720 | 1 680 | 897 | jeté (redondant, voir 1d) |
| R67 | DI000001 / DI000003 | BASE / 4 cadrans | ok | 178 | 46 | 4 | gardé |
| R67 | **grille D sans code calendrier** (C4) | HPH, HCH, **HPE, HCE, Pointe** | ok | 856 | 185 | 8 | **HPE/HCE/Pointe jetés (domaine)** |

Les autres grandeurs R64/R67 (CONS/DD, DQ, ERC, ERI, PMA, TF, PA…) ne portent que sur les PDL C1-C4. Elles sont écartées par conception (seul CONS/EA alimente les index) et ne figurent pas dans ce tableau. Elles sont dans la table longue complète.

### 1b. Côté fournisseur (écarté par conception aujourd'hui, sauf repli R67 sur la grille F)

Les calendriers fournisseur sont nombreux : 14 calendriers `FC…` dans R151, 22 dans R64, plus des `FP…`, `F` et `HoroF1`. Leurs classes forment un domaine **ouvert** :

- dans les 7 cadrans : BASE, HP, HC, très majoritaires ; HPH, HCH, HPB, HCB, rares (R64, 35 PDL) ;
- hors domaine : HPSEM, HCSEM, HPWE, HCWE (~270-280 PDL en R64, R15 et C15), BUHP, BUHC, BCHP, BCHC, RHP, RHC (calendriers à 6 classes, 2 à 6 PDL), HPMER, HCMER, HPLUN, HCLUN, HPDE, HCDE, HSCDE, EHPH, EHPB, EHCH, EHCB, SEM, WE, MER, JA, HPD, HCD, PF, P, HPE, HCE, THN, INCONNU ;
- registres sans classe `IDX_EAS_F1…F10` (R64, 897 PDL).

La PR #802 (16 colonnes `avant_/apres_index_fournisseur_<cadran>_kwh`) ne capterait donc, côté fournisseur, que les classes qui tombent dans les 7 cadrans. Au minimum les ~280 PDL en HPSEM/HCSEM/HPWE/HCWE resteraient vides.

### 1c. Perte due au seul domaine fermé (filtres actuels respectés)

| Flux | Valeurs filtrées | Valeurs jetées | Relevés amputés | Relevés vidés | PDL touchés / total |
|---|---:|---:|---:|---:|---:|
| R151 | 1 688 882 | 46 (0,003 %) | 46 | 46 | 14 / 1 027 |
| R15 | 101 241 | 2 | 2 | 2 | 1 / 1 794 |
| C15 | 12 339 | 2 | 2 | 2 | 1 / 1 794 |
| R64 | 1 077 708 | 0 | 0 | 0 | 0 / 1 728 |
| R67 | 1 585 | 486 (31 %) | 185 | 0 | 8 / 33 |

En R64, la perte C1-C4 n'apparaît pas dans ce tableau : le filtre `iv = '0'` l'écarte avant même le domaine (voir 1d).

### 1d. Pertes R64 qui ne viennent pas du domaine

| Calendrier | Motif | Valeurs | Relevés | PDL | Période |
|---|---|---:|---:|---:|---|
| D | `iv` absent (C1-C4, types RC/LC/RM) | 28 299 | 7 852 | 8 | 2024-05 → 2026-12 |
| D | classe absente, registre `IDX_EAS_D*` seul (type AS) | 6 720 | 1 680 | 897 | 2024-04 → 2026-12 |
| DI000003 | `iv = 8` | 16 | 4 | 4 | 2025-01 → 2026-07 |

- **Relevés AS en registres seuls.** Sur 1 083 couples (PDL, jour), 1 072 ont déjà un relevé AQ le même jour dans `flux_r64`. La perte est donc quasi redondante.
- **Correspondance registre ↔ classe.** Les points DI portent les deux à la fois. Sur toutes les correspondances observées, `IDX_EAS_D1` correspond à BASE (DI000001), HC (DI000002) ou HCB (DI000003) ; D2 à HP ou HPB ; D3 à HCH ; D4 à HPH. Il y a 1 exception sur environ 260 000 correspondances. Le registre n'est donc **pas** un cadran : son sens dépend du calendrier.

### 1e. Poids des classes hors domaine (somme des index distributeur, par relevé)

| Population | Relevés | Part hors domaine (médiane ; min-max) |
|---|---:|---|
| R64 C1-C4, classes HC, HP, P (5 PDL) | 5 216 | 2,5 % ; 1,3-4 % |
| R64 C1-C4, classes HPH, HCH, HPE, HCE (+ P) (3 PDL) | 2 636 | 54 % sans P ; 72 % avec P (53-74 %) |
| R151 INCONNU, R15/C15 THN | 50 | 100 % (relevé vidé) |
| R67 C4 (énergie, 8 PDL) | 185 périodes | 50 % au global ; 100 % d'avril à septembre, 6-31 % en hiver |

Les index étant cumulés, la « part de la somme des index » n'est qu'un ordre de grandeur. Pour R67, ce sont des énergies : la part mesure directement l'énergie perdue.

## 2. Équivalence long → large

| Flux | Lignes repivotées | Lignes `flux_*` (index non tous nuls) | long ∖ large | large ∖ long |
|---|---:|---:|---:|---:|
| R151 | 422 563 | 422 563 | 0 | 0 |
| R15 | 26 639 | 26 639 | 0 | 0 |
| C15 (avant + après, 14 colonnes) | 2 884 | 2 884 | 0 | 0 |
| R64 | 207 947 | 207 947 | 0 | 0 |

**0 écart.** Trois règles ont dû être rejouées à l'identique pour y arriver. Aucune ne tient aux cadrans, mais il faut les porter dans le pivot :

1. **Unité.** R151 convertit avec l'unité d'en-tête du fichier. R64 convertit avec l'unité du *premier* couple CONS/EA de la mesure, pas avec celle de chaque grandeur. Sur ce corpus, les deux coïncident.
2. **Dédoublonnage R64.** Le `qualify` (livraison la plus récente par PDL, type et date) s'applique aux lignes (mesure, date) qui ont au moins un point valide, **même hors domaine**. Une livraison qui n'a que des classes hors domaine peut donc gagner et vider le relevé. Ce cas n'est pas observé ici, mais le pivot depuis le long doit reproduire l'ordre « dédoublonner puis pivoter ».
3. **Dédoublonnage C15** (première publication par PDL, RSC, date et événement). Il est indépendant des cadrans et s'applique au grain événement.

Le large garde aussi des lignes dont **tous les index sont NULL**, sans signal : 6 112 en R151, 476 en R15, 427 en C15, 0 en R64. Ce sont des relevés sans classe distributeur (ou avec des classes hors domaine seulement) et les événements C15 sans index. Un test `warn` sur « classes non mappées » devrait distinguer ces deux cas.

**Constat annexe.** `flux_r15.id_calendrier_distributeur` est alimenté par `Id_Calendrier`, qui est le calendrier **fournisseur** : 26 718 lignes en `FC…`, 2 en `FN…`, 395 NULL. Pourtant R15 porte nativement `Id_Calendrier_Distributeur` (26 648 relevés). `famille_cadrans()` appliquée à R15 rendrait NULL. R15 n'entre pas dans le mart `releves`, donc il n'y a pas d'impact facturation aujourd'hui, mais c'est à vérifier dans un ticket séparé.

## 3. Coût

| Variante (relevés R151 + R15 + R64) | Lignes | Disque |
|---|---:|---:|
| Large, `releve_id` + 7 `index_*_kwh` (actuel) | 663 737 | 13,4 Mo |
| Large, 7 + 9 colonnes quasi vides | 663 737 | 13,4 Mo |
| Long étroit, (`releve_id`, cadran, valeur), même contenu | 2 576 552 | 26,0 Mo |
| Long filtré, domaine ouvert (5 flux, côté distributeur, filtres actuels) | 2 881 755 | 63,7 Mo |
| Long complet (5 flux, 2 côtés, toutes grandeurs et classes, colonnes texte non normalisées) | 4 573 866 | 111,9 Mo |
| *Base entière (JSON brut + tous les modèles)* | — | *1 031 Mo* |

- La compression DuckDB absorbe les colonnes creuses : ajouter des cadrans en large ne coûte presque rien en disque. Le coût du large est **schématique** (contrat, Pandera, fan-out), pas physique.
- À contenu égal, le long coûte environ 2 fois plus, parce que la clé se répète par cadran. Le long complet pèse environ 11 % de la base, et il n'a rien de normalisé (identifiants en texte, `date_releve` en texte).
- Build : la table longue complète se construit en 31 à 38 s (1 thread ; R151 lu deux fois, une par côté ; R64 avec toutes ses grandeurs). Les 5 `flux_*` actuels prennent 14,4 s. Repivoter depuis le long prend 0,1 à 2,3 s par flux. Un long limité au côté distributeur et à CONS/EA serait proche du coût actuel. L'extraction JSON reste de toute façon nécessaire pour les autres attributs des `flux_*`.

## 4. Surface d'impact

Décompte des fichiers qui citent `index_*_kwh`, `energie_*_kwh`, `col_index`/`col_energie`, `CADRANS` ou `pivot_cadrans` (hors docs).

| Couche | Fichiers (index) | Fichiers (énergie) | Variante A : long à l'entrée, large pour la facturation | Variante B : tout en long |
|---|---:|---:|---|---|
| dbt : macros `pivot_cadrans`/`conformer_releve`, `dbt_project.yml` | 3 | 2 | la macro pivote depuis le long | la macro disparaît ou change de rôle |
| dbt : `flux_r151/r15/r64/c15/r67` + `schema.yml` | 6 | 1 | lisent la couche longue au lieu du JSON pour les classes | changent de grain |
| dbt : `int_releves__c15`, mart `releves` | 2 | — | inchangés | réécrits |
| core/models (`cadrans`, `releve_index`, `chronologie_releves`, `periode_*`, `provision`, `aggregates`) | 3 | 6 | inchangés | schémas Pandera réécrits |
| core/pipelines (`energie`, `provision`, `turpe`, `facturation`) + builds (`contexte_mensuel`) | 3 | 5 | inchangés | réécrits (différences d'index, TURPE variable par cadran) |
| api/services (`chronologie`, `meta_periodes`, `turpe_variable`) | 3 | 3 | inchangés | réécrits |
| `source_hash` des méta-périodes (`releves_utilises` = registres non nuls parmi `CADRANS`, + `energie_base/hp/hc_kwh`) | 1 | — | inchangé tant que `CADRANS` ne bouge pas | changé |
| bot (`handlers/provision`) | — | 1 | inchangé | touché |
| electricore-client (`chronologie`, `meta_periodes`, `provision`, `turpe_variable`) | 2 | 4 | inchangé | contrat public cassé, version majeure |
| notebooks | 0 | 0 | — | (passent par le client et l'API) |
| tests (moteur + client) | 53 fichiers au total | | quasi aucun (plus des tests du long et du test `warn`) | massif |

Avec la variante A, tout ce qui est en aval des `flux_*` reste intact (0 écart démontré en §2). Le changement se concentre sur 5 modèles, 1 nouvelle couche et 1 macro. Avec la variante B, les ~30 fichiers de code et la cinquantaine de fichiers de tests ci-dessus sont touchés, ainsi que le contrat public du client.

## 5. Questions ouvertes pour le grill

1. **Où accrocher la couche longue.** Plusieurs options : une vue de staging par flux (`stg_*_classes`), un modèle `flux_*_cadrans` matérialisé par flux, ou un mart unique `releves_cadrans` qui fait l'union. Faut-il matérialiser ou garder une vue ? Le pivot a besoin des règles d'unité et de dédoublonnage de chaque flux (§2), ce qui plaide pour une couche longue **par flux**, en amont des `flux_*`.
2. **Clé de la ligne longue.** `releve_id` (clé métier, ADR-0028) + côté + calendrier + classe ? Ou `occurrence_id` + … (avant dédoublonnage) ? Que faire de `qualif` (avant/après C15, type R64) et du point/date R64 ? Et des doublons de classe constatés (même classe deux fois dans une mesure R64, 4 relevés) ?
3. **Périmètre de la couche longue.** Côté fournisseur, classe de mesure ≠ 1, injection, grandeurs R64/R67 autres que CONS/EA : faut-il tout garder (112 Mo) ou seulement le côté distributeur en CONS/EA avec domaine ouvert ?
4. **Correspondance classe → cadran canonique.** Faut-il une table versionnée (seed dbt ou `cadrans.py`) avec la clé (côté, calendrier ou famille, classe), plutôt que le `lower(classe) in CADRANS` d'aujourd'hui ? Questions précises :
   - HPE/HCE (C1-C4, « été ») : sont-ils des synonymes de HPB/HCB, ou une classe distincte ?
   - P/Pointe : fondue dans HPH, ou 8ᵉ cadran ?
   - THN et INCONNU (`DN999999`) : NULL assumé ?
   - Registres `IDX_EAS_D1…D4` : correspondance par calendrier (§1d) ?
   - Côté fournisseur, HPSEM/HCSEM/HPWE/HCWE → HP/HC ?
5. **Filtre `iv = '0'` de R64.** C'est lui, et non le domaine, qui jette tout le C1-C4. Faut-il traiter `iv` absent comme valide, ou le garder en colonne (qualité du point) dans le long ? Ce point est à trancher avant ou avec le format long, sinon l'ouverture du domaine reste sans effet en R64.
6. **R67 C4.** Une grille D sans code calendrier, avec HPE/HCE/Pointe, prend la priorité de rang 2 (« autre D ») devant F. Faut-il, pour ces 8 PDL, retomber sur F ou mapper vers les 4 cadrans ? Aujourd'hui, l'énergie d'été est perdue en entier.
7. **Test `warn`.** Faut-il compter les classes non mappées par (flux, côté, calendrier, classe), après les filtres de conception ? Dans quel modèle le poser : la couche longue ou un modèle d'audit à la manière d'`audit_sequences` ? Comment le distinguer des relevés vides sans classe (§2) ?
8. **Impact sur les PR en cours.**
   - #802 : les 16 colonnes fournisseur en large ne captent pas les ~280 PDL HPSEM/HCSEM/HPWE/HCWE. Le côté fournisseur serait-il naturellement long ?
   - #798 : le R17 déjà long, à aligner sur la même clé et le même nommage.
   - #806 : non examinée dans ce spike.
9. **ADR-0035 §1.** `CADRANS` reste la source unique du *large canonique*, et une nouvelle source (la table de correspondance) serait propriétaire du *domaine ouvert*. Faut-il amender l'ADR, ou en écrire un nouveau qui le prolonge ? Et ADR-0047 (R67 large) ?
10. **Constat annexe R15.** `id_calendrier_distributeur` porte le calendrier fournisseur (§2). À corriger dans le même chantier ou à part ?

## Limites

- Une seule base (EDN, sauvegarde du 19/12/2026). Les flux C1-C4 n'y concernent que 8 PDL, et le R67 seulement 33 PDL (prestation ponctuelle).
- La sémantique des classes C1-C4 (HPE/HCE/P) et des registres `IDX_EAS_*` est observée, pas vérifiée dans la documentation Enedis.
- Équivalence démontrée sur ce corpus uniquement. Le cas « une livraison R64 avec seulement des classes hors domaine gagne le dédoublonnage » n'est pas présent ici.
- Les tailles sont mesurées par différence de fichiers DuckDB (précision ±1 Mo). Le long n'est pas normalisé : une version avec des ENUM et des dates typées serait plus petite.
- Le R67 n'est pas couvert par le contrôle d'équivalence (seulement par l'inventaire), à cause de sa règle de priorité de grille.
- La surface d'impact est un décompte par fichiers et motifs de noms de colonnes. Elle n'inclut pas les usages dynamiques (`pl.col("^index_.*$")`, etc.).

## Repro

```bash
# 0. récupérer les scripts retirés du dépôt
git checkout 5f1de2e -- 'docs/spikes/cadrans-long/*.py' 'docs/spikes/cadrans-long/*.sql'
# 1. flux_* reconstruits avec le code de main (base de copie !)
DBT_DUCKDB_PATH=<copie.duckdb> .venv/bin/dbt run --select flux_r151 flux_r64 flux_r15 flux_c15 flux_r67 \
  --project-dir electricore/ingestion/dbt --profiles-dir electricore/ingestion/dbt
# 2. spike (base ouverte en lecture seule ; table longue et bases de taille dans le dossier de travail)
.venv/bin/python docs/spikes/cadrans-long/spike_cadrans_long.py <copie.duckdb> [dossier_travail]
```
