# Contexte — ingestion

Vocabulaire spécifique à l'ingestion des flux Enedis vers DuckDB. Les concepts métier portés par ces flux (PDL, événements contractuels, etc.) sont définis dans [`electricore/core/CONTEXT.md`](../core/CONTEXT.md).

## Flux Enedis

**Flux** :
Fichier de données émis périodiquement par Enedis aux fournisseurs, au format XML ou CSV. Chaque type a un code (C15, R151…) et un contenu spécifique.

**C15** :
Flux d'événements contractuels (MES, RES, MCT…). Source de l'historique du périmètre.

**R151** :
Flux de relevés périodiques des Linky communicants, sur abonnement quotidien ou mensuel (index par cadran, et Pmax non extraite). Source principale du calcul de consommation. Convention de date « fin de journée » — voir [ADR-0003](../../docs/adr/0003-r151-date-harmonisation.md).

**R15** :
Flux de relevés C5 publiés à chaque relevé — surtout cyclique (moisniversaire, au moins tous les deux mois), plus les relevés d'événements (mise en service, changement de fournisseur, contestation…).

**R64** :
Flux de relevés au format JSON, séries temporelles plus granulaires.

**F12** :
Facturation distributeur C2-C4, émise au fil de l'eau (quotidienne dès qu'un élément est à facturer), détaillée par sous-lot et par élément valorisé ; reliée au R17 par sous-lot.

**F15** :
Facturation distributeur détaillée, utilisée pour valider les calculs TURPE.

**X12 / X13** :
Flux quotidiens de suivi des *affaires* SGE (cycle de vie des demandes de prestation). **X12** = affaires initiées par l'instance ; **X13** = affaires initiées par d'autres acteurs sur nos PDL (quasi vide en C5 — 35 affaires en 16 mois sur le corpus EDN, vs 1606 en X12). Même schéma XSD (racine `<affaires>`), distingués par le nom de fichier ; matérialisés **ensemble** dans `flux_affaires` avec une colonne `origine` ∈ {`initiee`, `recue`}. Snapshots cumulatifs : chaque jour reprend toute la liste de jalons d'une affaire qui a bougé → grain `flux_affaires` = un jalon, dédupliqué sur la clé logique `(affaire, num)`. Concepts portés (affaire, prestation, jalon, état) définis dans [`electricore/core/CONTEXT.md`](../core/CONTEXT.md).

**Renvoi d'événement C15** :
Ré-émission par Enedis, dans une livraison C15 ultérieure, d'un événement déjà publié (même situation contractuelle, même instant, même type d'événement). Le renvoi **n'est pas une correction** : il recolle sur l'ancien événement la **situation au moment de l'extraction** (une MES renvoyée après la résiliation arrive « RESILIE »). Cas observé : vague du 15 au 18/10/2026 qui ajoutait les nouvelles plages heures creuses saisonnalisées à des événements d'août-septembre. **La première publication fait foi** : elle seule décrit la situation à l'instant de l'événement. C'est l'inverse des *snapshots cumulatifs* X12/X13 et des re-livraisons R64, où la plus récente gagne parce qu'elle corrige.
_Éviter_ : « correction C15 » (rien n'indique qu'un renvoi corrige) ; appliquer au C15 la règle « la plus récente gagne » des affaires.

**Mesures facturantes (R67)** :
**Énergies de consommation** *retenues pour la facturation*, par **période** et par cadran (`etapeMetier = FACT`), portées en **deux grilles parallèles** qui réconcilient (à l'arrondi cadran près) — *distributeur* (les 4 cadrans saisonniers HPH/HPB/HCH/HCB, pour le TURPE ; en C4, sans code calendrier, HPH/HCH/HPE/HCE/Pointe, l'été HPE/HCE tombant sur hpb/hcb, ADR-0061) et *fournisseur* (le tarif de facturation : Base ou HP/HC). Contrairement à un **relevé d'index** (cumul à un instant), R67 porte de l'**énergie déjà différenciée sur une période** → **asset parallèle, hors de l'union `releves`** (modèle figé en [ADR-0047](../../docs/adr/0047-flux-r67-energie-par-periode-distributeur-hors-releves.md)). Le flux **R67** les publie **à la demande** (prestation **M023**, ponctuelle, JSON). Réservé au **fournisseur titulaire actif** ; profondeur restituée = `max(aujourd'hui − 36 mois, dernière mise en service)` — **deux bornes RGPD distinctes** : le *mur occupant* (jamais la donnée d'un occupant précédent — coupée à la dernière MES) et l'*horizon de rétention glissant* (36 mois). Conséquence : sur un **CFNE** (même foyer, MES ancienne) il remonte *avant* l'entrée chez le fournisseur → sert l'amorçage (*cold-start*) de la *provision d'énergie* d'un mensualisé ; sur un **MES/PMES** (nouvel occupant) il est coupé à l'entrée → sans valeur. Les **régularisations** (révision physique d'une consommation estimée) peuvent être **négatives**. Ingestion figée en ADR-0047 ([#214](https://github.com/Energie-De-Nantes/electricore/issues/214), brique de l'épique [#191](https://github.com/Energie-De-Nantes/electricore/issues/191)).
_Éviter_ : confondre avec les *mesures fines* (courbe de charge R63/R66, soumises au consentement CDC) ; « 60 mois » (la profondeur effective constatée est 36 mois).

**C12** :
Flux de description contractuelle des PRM du segment C2-C4 (>36 kVA, SGE GUI 0129) ; même
plomberie que C15 mais sans `Segment_Clientele` natif (segment inféré) ni attribut fiscal ;
une ligne par (PRM, bloc *Type_Evenement*, *Situation_Contractuelle*), natures
d'événement cumulées en liste (`natures_evenement`), booléens de type de bloc
(`type_contractuel`…) ; doublon exact d'un bloc repris dans la livraison suivante écarté,
**la première publication fait foi** (comme le *renvoi* C15) ; puissance par classe temporelle
TURPE → pivot par le seed de correspondance vers les 4 cadrans C4, la Pointe et le scalaire mono ; classes HTA
restantes non mappées (gardées) ; `Personne_Morale` (`Raison_Sociale`, `Code_APE`) = proxy
nature économique pour l'accise (#226). Voir [ADR-0051](../../docs/adr/0051-flux-c12-spine-c4.md).

**R17** :
Flux d'index et de consommations des PRM du segment C2-C4 (SGE GUI 0131), dont
l'autoconsommation collective (`Type_PRM`, types de mesure `EAAUTO`/`EAALLO`). Linéarisé en
`flux_r17` au format **long** — une ligne par (relevé, type de mesure, classe temporelle),
grille distributeur seule, copie de la couche longue `int_r17__index_par_classe` (ADR-0061) — car ses classes (Pointe, HPH, HCE, demi-saisons…) et ses types
de mesure (active, réactive, dépassements, puissance atteinte) débordent le domaine fermé
des cadrans. Hors de l'union `releves`. Table brute optionnelle : sans PRM C2-C4, jamais de R17 ([#647](https://github.com/Energie-De-Nantes/electricore/issues/647)).

**CAR (Consommation Annuelle de Référence)** :
Consommation annuelle de référence qu'Enedis recalcule à chaque relève (profilage des points non télérelevés). Alternative *théorique* à R67 pour estimer une provision — un seul nombre annuel, auto-tenu par Enedis — mais **absente de tout flux ingéré** : l'obtenir exigerait l'API SGE web-service (candidat non bâti, [#207](https://github.com/Energie-De-Nantes/electricore/issues/207)). Porte la même borne *mur occupant* que les *mesures facturantes*.

---

## Pipeline d'ingestion

**Mode d'ingestion** :
Paramètre du pipeline d'ingestion sélectionnant l'étendue de l'exécution :
- `test` : 2 fichiers (validation rapide)
- `all` : tous les flux
- `rebuild` : re-matérialise depuis le brut, zéro réseau
- `resync` : purge l'état incrémental + re-télécharge tout
- une liste de *flux connus* (`r151 c15`…) : ces flux-là uniquement

**Job d'ingestion** :
Exécution asynchrone du pipeline d'ingestion déclenchée via l'API (`POST /ingestion/run`). Identifié par un UUID, doté d'un statut (`running`, `completed`, `failed`) et d'une sortie (`output` ou `error`).

**Scheduler** :
Conteneur Docker qui déclenche périodiquement l'ingestion via cron et un appel HTTP à `/ingestion/run` — pas de logique métier embarquée. Voir [ADR-0011](../../docs/adr/0011-deploiement-vps-docker.md).

**Mouvement** :
Chaîne de rapatriement des archives depuis l'**URL source** jusqu'au document brut déposé : listing | déchiffrement | extraction | dépôt. Indifférente au protocole — le backend est choisi par le schéma de l'URL (`sftp://` en production, `file://` en test ou dépôt local) : la capacité « récupérer les archives » se prouve sur un bucket local, seul le transport change.
_Éviter_ : « SFTP » comme nom de la capacité (le SFTP n'est qu'un transport possible de l'URL source).

**Transformer** :
Étape unitaire et composable de transformation d'un fichier, sous forme d'*adapter* DLT mince autour d'un noyau pur (`crypto.py` déchiffrement AES, `archive.py` extraction ZIP, `parsers.py` linéarisation). Les transformers se chaînent via le `|` de DLT : `encrypted | decrypt | unzip | parse`.

**Linéarisation** :
Transformation d'un document hiérarchique (XML, JSON) en lignes plates typées. Vit dans les **modèles dbt** (`ingestion/dbt/models/` : staging = éclatement en occurrences, flux_* = sélection WHERE + pivot cadrans + types XSD), cf. [ADR-0020](../../docs/adr/0020-linearisation-en-dbt.md). Le seul étage Python est `xml_vers_dict` (conversion générique XML → dict, politique « conteneur = liste »), avant dépôt du document intégral en colonne JSON (`flux_raw.raw_*`). L'ex-moteur Python piloté par `flux.yaml` (hérité de la lib `electriflux`) a été retiré (#138).
_Éviter_ : extraction (collision avec le E de ETL = récupération SFTP), parsing tout court (la sélection est constitutive).

**Configuration de flux** :
Entrée de `flux.yaml` réduite au **mouvement** : `file_pattern` (glob SFTP des zips), `format` (xml/json) et `file_regex` (fichiers à extraire). Le contrat de sélection vit dans les modèles dbt — ce qui n'est pas sélectionné par un modèle reste néanmoins disponible dans le brut (`flux_raw`), re-matérialisable à volonté (`ingestion.py rebuild`).

**Flux connu** :
Type de flux enregistré dans la *configuration de flux*. Source unique de vérité de « quels flux existent » : toute autre liste de flux — flux déclenchables par un *job d'ingestion*, menus opérateur, registres de lecture — en **dérive** ou lui est **comparée** (test de parité), jamais recopiée à la main.
_Éviter_ : recopier la liste ailleurs (toute copie manuelle dérive en silence — un flux ajouté n'apparaît pas dans les copies).

---

## Complétude des flux

**Numéro de séquence** :
Compteur sur 5 chiffres (00001 → 99999) porté par le **nom** de chaque archive Enedis, incrémenté de 1 à chaque flux produit — lisible sans déchiffrer. Repris aussi dans le nom de chaque XML de l'archive (`…_<seq>_FA.xml`, `…_<seq>_XXXXX_YYYYY.xml`) : l'audit le tient pour reçu s'il est vu dans l'un **ou** l'autre (#649). C'est le seul témoin qu'Enedis fournit pour prouver qu'aucune archive n'a été manquée.
_Éviter_ : confondre avec `Num_Sequence` du contenu C15/C12 (numéro de la situation contractuelle d'un PRM, sans rapport).

**Clé de séquence** :
Périmètre au sein duquel un *numéro de séquence* est continu — **propre à chaque type de flux** : (contrat, DIR) pour C15/R15, sextuplet contrat×DIR×type_facture×fréquence×type_client pour F15, triplet contrat×DIR pour F12, contrat seul pour C12/R17, destinataire×flux pour X12/X13 (le `<num_contrat>` ajouté au nom d'archive par GUI.0322 v2.5.0 reste hors clé), abonnement pour R151, demande pour R64. Un contrôle qui ignore la clé produit de faux trous en pagaille (une séquence *par DIR* pour C15/R15).

**Trou de séquence** :
Numéro absent entre deux numéros observés d'une même *clé de séquence* : l'archive a été émise par Enedis mais n'a jamais atterri (jamais reçue, ou reçue et jamais déchiffrée/traitée — les deux sont des anomalies). Un trou n'est constatable qu'*entre* deux numéros observés : la queue de séquence est invérifiable jusqu'à l'arrivée du numéro suivant. Une séquence peut légitimement **redémarrer** à 00001 (F15 à la bascule Ginko v2) — un redémarrage n'est pas un trou.

**Compteur intra-zip** :
Paire `XXXXX_YYYYY` dans le nom de chaque XML d'une archive (C15, R15, C12, R17, X12, F12) : « fichier X sur Y » — un dézippage est complet ssi chaque rang de 1 à Y est présent une fois, avec un Y identique sur tous les fichiers (des Y distincts = archive malformée). **R151 fait exception** : son compteur est *inter-zips* (un XML par zip, Y = nombre de zips de la même séquence). Les archives de facturation portent en plus des fichiers **hors numérotation** au suffixe explicite : `_FA` (données générales, obligatoire — F15 et F12) et `_FR` (récapitulatif, F12) ; seuls les fichiers de détail portent le compteur.

---

## Déchiffrement

**Trousseau de clés AES** :
Ensemble des clés AES qu'Enedis a successivement utilisées pour chiffrer les flux d'une instance. Une clé a une **fenêtre de validité** temporelle : les fichiers de l'archive historique sont chiffrés par la clé en vigueur à leur date d'émission. Le chiffrement lui-même a évolué dans le temps — bascule **AES-128 → AES-256 dans la nuit du 8 au 9 juin 2026** — qui a changé de **schéma de déchiffrement** (voir ci-dessous), pas seulement de longueur de clé (16 → 32 octets). Sélection **par essai** : on tente les clés du trousseau (ordre indifférent — coût négligeable), le déchiffrement est son propre oracle (padding PKCS7 + magic bytes ZIP). La **fenêtre de validité** d'une clé reste un concept (la période où Enedis l'a employée) mais n'est **ni configurée ni dérivée** : la sélection par essai n'en a pas besoin. Une **lacune de couverture** — un segment de l'archive qu'aucune clé du trousseau ne déchiffre, c.-à-d. une clé manquante — se révèle à l'usage par l'**escalade d'échec de chaîne** (voir ci-dessous : le job d'ingestion passe à `failed`, le bot alerte), pas par un utilitaire de bornes dédié (écarté, YAGNI). Registre **runtime** (secret, par-instance, ajouté au déploiement), pas réglementaire. Le trousseau accepte un nombre arbitraire de clés et **supersède** la rotation à deux clés ([ADR-0008](../../docs/adr/0008-rotation-cles-aes.md)), stopgap qui ne couvrait qu'une rotation.
_Éviter_ : « clé courante » au singulier (le trousseau est pluriel par construction).

**Schéma de déchiffrement** :
Façon dont l'**IV** (vecteur d'initialisation) d'un fichier est obtenu — deux schémas coexistent dans le trousseau. **IV-fixe** (AES-128 legacy) : l'IV est un second secret livré par Enedis, configuré à côté de la clé et réutilisé pour tous les fichiers. **IV-préfixé** (AES-256, à partir de juin 2026) : Enedis ne livre que la clé ; chaque fichier porte son propre IV **en clair dans ses 16 premiers octets** (frais à chaque fichier, donc non secret — c'est le pattern AES-CBC canonique). Une entrée de trousseau **sans IV configuré** dénote le schéma IV-préfixé ; **avec** IV, le schéma IV-fixe — le routage clé→schéma est donc 1:1 par construction (l'opérateur configure l'IV ssi Enedis le fournit). L'oracle par essai sépare les schémas sans faux positif croisé.
_Éviter_ : confondre l'IV avec la clé (l'IV préfixé n'est **pas** un secret, ne le mets pas dans le trousseau).

**Escalade d'échec de chaîne** :
Politique qui fait passer un job d'ingestion à `failed` (→ alerte bot) quand **un flux a des fichiers mais ne produit aucun document, malgré au moins un échec** — quel que soit l'étage de la chaîne `decrypt | unzip | parse` qui l'a rendu muet (clé AES manquante au déchiffrement, zips tous corrompus à l'extraction, documents tous malformés à la linéarisation). Discipline uniforme des trois étages : **attraper → compter → continuer** — un fichier fautif est compté dans le `StatsChaine` du flux (`echecs_dechiffrement`/`echecs_extraction`/`echecs_linearisation`) puis sauté, jamais une raison d'interrompre le run. Le prédicat unique « flux aveugle » = `documents == 0 ET echecs() > 0` ; c'est l'`echecs()` **explicite** qui distingue un flux *drop-par-erreur* (escalade) d'un flux **vide par nature** (un zip déchiffrable mais sans fichier interne correspondant — R64 de l'ère CSV, smoke `max_files` — `echecs() == 0` ⇒ **jamais** d'escalade). Un échec **isolé** noyé dans des documents sains (`documents > 0`) est toléré, compté, visible. Généralise l'ancienne « escalade d'échec de déchiffrement » ([ADR-0037](../../docs/adr/0037-trousseau-cles-aes-n-cles-selection-par-essai.md) §Extension, [#445](https://github.com/Energie-De-Nantes/electricore/issues/445)). Motivation : un document malformé faisait sinon **aborter tout le landing** (dlt lève `PipelineStepFailed` sur une exception non rattrapée d'un transformer → tous les flux du cycle perdus).
_Éviter_ : « escalade de déchiffrement » au singulier (l'escalade couvre désormais toute la chaîne, pas le seul AES) ; confondre *vide par nature* (toléré) et *flux aveugle* (escaladé).

---

## Relais

**Relais de flux** :
Outil autonome, pose-et-oublie, qui recopie les flux Enedis **déjà déchiffrés** vers le SFTP d'un partenaire — conteneurisé depuis [#657](https://github.com/Energie-De-Nantes/electricore/issues/657) : timer systemd dédié → `docker compose run --rm` (mini-compose `deploy/relais/compose-relais.yml`, tag `RELAIS_VERSION` découplé d'`ELECTRICORE_VERSION`), pipeline dlt et DuckDB **distincts** de l'ingestion principale ([`electricore/ingestion/relais/pipeline.py`](relais/pipeline.py)). Réutilise les briques stables de l'ingestion (`crypto`, `archive`, `create_sftp_resource`, `etape_chaine`) mais n'importe **jamais** son runner, son curseur ni son état — garde d'indépendance vérifiée statiquement et dynamiquement (`tests/ingestion/test_relais_independance.py`, `MODULES_INTERDITS`) : une évolution du runner ne doit jamais casser le relais sans qu'on l'ait touché. Boucle de **balayage réconciliant** (re-liste toute la source à chaque run, `incremental=False`), pas d'inotify — la continuité tient par le re-listing, pas par la détection d'événements ([#637](https://github.com/Energie-De-Nantes/electricore/issues/637)). Un ELT à lui seul depuis [#646](https://github.com/Energie-De-Nantes/electricore/issues/646) (mouvement → journal → *vue d'audit du relais*), deux orchestrations de briques communes avec l'ingestion.
_Éviter_ : le confondre avec l'ingestion elle-même (DuckDB, `flux_raw`, dbt des flux linéarisés) — le relais ne produit qu'un journal de livraisons et sa vue d'audit passive, aucune table exploitable par les pipelines core.

**Journal enrichi** :
Tout zip **vu** au balayage entre dans le journal (`relais_livraisons`), pas seulement les livrés — `statut` ∈ {`vu`, `pousse`, `amorce`, `echec`} ([#646](https://github.com/Energie-De-Nantes/electricore/issues/646)). `vu` : zip listé mais jamais candidat au push (exclu par le filtre `flux`) — journalisé une seule fois, pas rejoué à chaque passage. `echec` couvre **deux étages** depuis [#692](https://github.com/Energie-De-Nantes/electricore/issues/692) : un zip **indéchiffrable** (trousseau incomplet, rotation de clé Enedis — le décryptage ne produit rien ; journalisé par un wrapper observateur autour de la brique decrypt, la sortie du decrypt alimentant directement le push, un échec n'y transite donc pas naturellement) ou un push tenté et raté (cible injoignable, contrôle intra-zip, vérification d'écriture). Dans les deux cas retenté au passage suivant par le balayage réconciliant, jamais silencieusement perdu — une ligne par zip et par run, **sans dédup** (le journal est append-only, la répétition d'un `echec` trace la durée d'un trou de clé ou d'une panne de cible). Motivation : l'audit de réception (*vue d'audit du relais*) porte sur ce qu'Enedis a **émis**, pas seulement sur ce que le relais a réussi à pousser — un zip en échec prouve quand même l'existence de son numéro de séquence. La vérification de complétude (`zips_non_relayes()`) sait restreindre l'écart aux flux **dus** au partenaire (`flux_filtres`, même sémantique que le filtre `flux`, [#683](https://github.com/Energie-De-Nantes/electricore/issues/683)) — sans ce filtre, les zips `vu` hors liste (X13, LTE01, R63…) noient les vrais manquants.
_Éviter_ : filtrer `zips_non_relayes()` sur *toute* présence en journal (un zip `vu`/`echec` n'est **pas** relayé, seuls `pousse`/`amorce` comptent) — piège symétrique à celui déjà documenté pour l'amorçage ; croire qu'un zip indéchiffrable peut atterrir `'vu'` — l'échec de déchiffrement est journalisé **avant** la passe `'vu'` du même run, jamais l'inverse ([#692](https://github.com/Energie-De-Nantes/electricore/issues/692)).

**Vue d'audit du relais** :
`journal.relais_audit_sequences`, matérialisée par un mini-projet dbt **embarqué** (`electricore/ingestion/relais/dbt/`) en fin de chaque passage de balayage, même process — connexion dbt ouverte puis refermée par la passe, la base journal reste requêtable entre deux passages du timer ([#646](https://github.com/Energie-De-Nantes/electricore/issues/646)). Réutilise la macro `audit_sequences` du projet dbt principal ([#645](https://github.com/Energie-De-Nantes/electricore/issues/645)) en **package local** (`packages.yml` → `local:`) — zéro règle de nomenclature dupliquée. Le journal n'a pas de table par flux (contrairement à l'ingestion) : le code flux est dérivé du nom de zip lui-même. Vue **passive**, comme côté ingestion : aucune alerte de trous côté relais, sa supervision reste `StatsRelais`/le code de sortie du processus — la vue sert la consultation à la demande (rapprochement Haulogy). Dégradée (loggée, jamais levée) sur échec dbt : la mission de mouvement du relais ne dépend jamais de cet étage.
_Éviter_ : câbler un data test `aucune_anomalie` sur cette vue (romprait la propriété passive) ; croire qu'un échec dbt fait échouer le relais (seul `relais_aveugle()` gouverne l'escalade).

**Amorçage** :
Acte **unique** (`relais seed --avant <date>`) qui marque tous les zips de la source antérieurs à une date comme livrés **sans les pousser** — évite de noyer le partenaire dans tout l'historique au tout premier run. Remplace un ancien filtre `depuis` en config (retiré, [#643](https://github.com/Energie-De-Nantes/electricore/issues/643)) : un knob de config **permanent** était la mauvaise forme pour un geste qui ne doit se produire **qu'une fois**, à la mise en service. Écrit dans le **même état** `zips_livrés` que le push normal (sinon le run périodique repousserait tout ce que le seed vient de marquer) et journalise avec `statut='amorce'` (distinct de `statut='pousse'`, un push réel) — sans cette ligne de journal, `zips_non_relayes()` (vérification de complétude) remonterait à vie des milliers de faux positifs sur les zips amorcés. La sortie CLI du seed annonce son compte (« ✅ Amorçage : N zip(s) marqués livrés », [#684](https://github.com/Energie-De-Nantes/electricore/issues/684)) — le chiffre de contrôle immédiat, sans requête duckdb manuelle. **Refuse par défaut** si le journal contient déjà des livraisons (`--force` outrepasse) : c'est la seule opération du relais capable de fabriquer un « oubli définitif » — lancée par erreur après la mise en service, elle enterrerait silencieusement tout ce qui restait à relayer. `pipelines_dir` est épinglé à `destination_db.parent` (pas le défaut `~/.dlt/pipelines`, dépendant du `HOME` de l'utilisateur qui lance) : c'est ce qui garantit que le seed (`docker compose run` manuel) et le timer (même conteneur, uid 1000) lisent et écrivent le **même** état — `/data` du volume nommé `relais_data` depuis [#657](https://github.com/Energie-De-Nantes/electricore/issues/657).
_Éviter_ : relancer un seed sans vérifier `zips_livrés` (le refus par défaut existe pour ça) ; confondre l'amorçage avec le filtre `flux` (liste de codes, permanent, toujours en config, lui).

**Vérification d'écriture** :
Après chaque dépôt SFTP côté relais, la taille distante est comparée à la taille locale juste écrite ([#646](https://github.com/Energie-De-Nantes/electricore/issues/646)) — un dépôt tronqué **n'est pas** marqué livré, retenté au passage suivant par le balayage réconciliant. Même direction d'échec sûre qu'une cible injoignable : jamais un oubli, toujours un re-push.

**Contrôle intra-zip (relais)** :
Au dézippage, avant tout push, le relais vérifie que le *compteur intra-zip* (`_XXXXX_YYYYY`, glossaire « Complétude des flux ») est complet — **R151 excepté** (compteur inter-zips, sans objet à l'intérieur d'un seul zip). F15 : vérifie en plus la présence d'un fichier de données générales, distinct des fichiers de détail numérotés. Toute incohérence → **rien n'est poussé** pour ce zip, échec compté (`StatsRelais.echecs_push`) et journalisé (`statut='echec'`), alerté (log `WARNING`, même canal que tout échec de push) — jamais un lot partiel silencieux chez le partenaire.
_Éviter_ : confondre avec le contrôle intra-zip *rétrospectif* du mart d'ingestion (`audit_sequences`, #645) — celui-ci constate après coup depuis le landing ; celui du relais bloque *avant* le push, en amont de toute persistance.

**Relais aveugle** :
Extension du *flux aveugle* (ADR-0037 §Extension) au relais, elle-même étendue au déchiffrement ([#692](https://github.com/Energie-De-Nantes/electricore/issues/692)) : un run qui n'a **rien livré** (0 push réussi) malgré **au moins un échec**, de push OU de déchiffrement — `StatsRelais.relais_aveugle()` = `pousses == 0 ET (echecs_push + len(zips_indechiffrables)) > 0`. La part déchiffrement se lit sur les **zips indéchiffrables** (les noms qui alimentent le journal `statut='echec'`), jamais sur un compteur : une seule vérité pour l'escalade, le journal et le résumé CLI ([#695](https://github.com/Energie-De-Nantes/electricore/issues/695) — le pourquoi de cette unification vit dans les docstrings de `StatsRelais`). L'escalade **s'arrête au processus** : `main()` (`__main__.py`) sort en code non-zéro, systemd marque l'unité `failed`. Avant #692, une rotation de clé Enedis (tous les zips indéchiffrables, aucun n'atteignant jamais l'étage push) affichait `✅ Relais : 0 candidat(s)…` et sortait 0 — **pour toujours** : le scénario fondateur de l'escalade, manqué côté déchiffrement, le reproche exact adressé à inotify dans #637. Un échec **isolé** noyé dans des push réussis (`pousses > 0`) n'est **pas** aveugle — toléré, retenté au run suivant par le balayage réconciliant ; **même règle** pour un échec de déchiffrement isolé (sémantique tolérante inchangée par #692). Pas de surface API/bot pour cette escalade : le relais est délibérément hors de la stack d'ingestion, et la chaîner à la surveillance bot demanderait un journal interrogeable côté bot (tranche distincte, non retenue).
_Éviter_ : croire que l'escalade remonte au bot (elle s'arrête à `journalctl`/`systemctl status`) ; confondre avec le *flux aveugle* de l'ingestion (même forme de prédicat, deux compteurs et deux processus différents) ; croire que seul le push est compté dans le prédicat (le déchiffrement l'est aussi depuis #692), ou qu'un compteur de la brique decrypt gouverne la décision (ce sont les noms journalisés, #695).
