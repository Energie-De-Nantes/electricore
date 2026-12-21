# Changelog — electricore-client

Toutes les évolutions notables de ce paquet sont consignées ici.
Le format suit [Keep a Changelog](https://keepachangelog.com/fr/1.0.0/) ;
le versionnage suit [SemVer](https://semver.org/lang/fr/).

## [Unreleased]

## [0.8.1] — 2026-12-21

### Corrigé
- `LigneTurpeVariable.energie_pointe_kwh` (#837, ADR-0061) : la requête du calculateur TURPE
  variable porte désormais les 8 cadrans. Champ additif et nullable, contrat v1 inchangé.
  Avant, une énergie de pointe envoyée était ignorée sans erreur (`extra="ignore"`). Le
  serveur l'accepte sans la tarifer : la pointe est hors des cadrans tarifés.

## [0.8.0] — 2026-12-19

### Ajouté
- Pointe, 8ᵉ cadran (#819, ADR-0061) : options C4/HTA « avec pointe ». Champs additifs,
  vides (`None`) en C5 et sur une base bâtie avant cette version :
  - `index_pointe_kwh` : `ObjetReleve`, `LigneReleve` ;
  - `energie_pointe_kwh` : `PeriodeMeta`, `LignePeriodeEnergie`, `EstimationProvision`
    (plus `energie_pointe_mensuel_kwh`).
  Hors synthèse HP/HC (hp ← hph + hpb) ; compte dans le total consommé.

### Modifié
- `PeriodeMeta.source_hash` (contrat v3 inchangé) : `energie_pointe_kwh` entre dans
  l'empreinte, donc **toutes les empreintes changent une fois** ; l'ERP re-tire toutes les
  méta-périodes au premier tirage après le déploiement.

## [0.7.0] — 2026-12-18

### Ajouté
- Méthode `sante(mois, sujet, code)` : GET `/sante` (#786, ADR-0060). Rend les
  *signalements* du mois, des faits sans gravité ni mémoire : un code stable, un sujet
  (liste fermée `TypeSujet`) et les chiffres mesurés. Codes : `borne_manquante`,
  `sequence_manquante`, `job_ingestion_en_echec`, `taux_perime`.
  Modèles `Sante`, `Signalement`, `Sujet` (contrat v1). Un code inconnu se désérialise.
- `PeriodeMeta.signalements` (contrat v3 inchangé, champ additif, #787, ADR-0060) : les
  signalements de `GET /sante` dont le sujet est ce contrat sur ce mois, `[]` quand rien.
  Hors `source_hash` : l'ERP remplace le tableau à chaque tirage, même à empreinte inchangée.
- Méthode `etat_enedis(rsc)` : POST `/perimetre/etat-enedis` (#783, ADR-0059). Un appel
  rend l'état Enedis de toutes les RSC de l'appelant, les points en service qu'il n'a pas
  cités et l'état du dernier mois révolu. Modèles `EtatEnedisRequest`, `EtatEnedis`,
  `EtatContrat`, `PointSansContrat`, `EtatMois` (contrat v1). Ingestion en cours →
  `IngestionEnCours` ; base incomplète → `PreconditionNonRemplie`.
- `PeriodeMeta` (contrat v3 inchangé, champs additifs) : `formule_tarifaire_fournisseur`,
  `date_changement_formule_fournisseur`, `nouvelle_formule_tarifaire_fournisseur`, `ventilation_hp_hc_complete`.

## [0.6.0] — 2026-10-31

### Ajouté
- Déclaration CTA parc entier, sans Odoo (#651, ADR-0058) :
  - `ElectricoreArrowClient.declaration_cta(trimestre)` (extra `[arrow]`) : GET
    `/taxes/cta/declaration.arrow`, grain RSC × mois (assiette TURPE fixe, taux,
    CTA, trimestre) avec `source_hash` par ligne, `empreinte_trimestre` et
    `version_empreinte` ;
  - `ElectricoreClient.declaration_cta_xlsx(trimestre)` : octets du XLSX
    (Résumé avec empreinte / Par taux / Détail), le document de référence à enregistrer
    tel quel.
  Un trimestre non terminé lève `PreconditionNonRemplie` (422 `precondition`) ;
  sans trimestre, seuls les trimestres terminés sont servis.

## [0.5.0] — 2026-07-12

### Ajouté
- Méthode `provision_estimation(pdl)` : GET RPC typé `/provision/estimation`,
  estimation de provision d'un lissé dérivée de R67 (cold-start, ADR-0048,
  #630). `RapportProvision` en kWh, zéro € ; `flux_r67` absent → 503
  `precondition` → `PreconditionNonRemplie`.
- Méthode `sorties(rsc=...)` : POST `/perimetre/sorties`, fin de souscription
  gouvernée par le fait C15 (souscriptions_odoo#21, ADR 0031 côté addon,
  #632). Renvoie une `LigneSortie` (code `RES`/`CFNS`, `date_sortie` jour
  civil demi-ouvert ADR-0042/0052) pour chaque RSC **sortie** du lot demandé
  — une RSC encore présente ou inconnue n'apparaît simplement pas (pas
  d'erreur, cas nominal). Modèles `SortiesRequest` / `LigneSortie`
  single-sourcés.

## [0.3.0] — 2026-07-08

### Ajouté
- Méthode `prestations(rsc=...)` : flux JSONL typé de `PrestationF15`, les
  prestations et indemnités ponctuelles du flux F15 (`unite='UNITE'`) à
  refacturer côté Odoo (contrat v1, souscriptions_odoo#37). Pull-tout sans
  fenêtre temporelle ni pagination — dédup côté consommateur par
  `reference`, une **référence de contenu electricore** (sha256 tronqué du
  contenu canonique de la ligne, construit en Python pur ; ce n'est pas une
  référence Enedis, le F15 n'a aucun identifiant de ligne). Contrat :
  `docs/contrat-prestations.md`.

## [0.2.0] — 2026-07-02

### Ajouté
- **Discrimination des erreurs par l'en-tête `X-Error-Kind`** (#424) : le
  transport ne mappe plus sur le seul code HTTP. `503 + ingestion_lock` →
  `IngestionEnCours` ; `422 + precondition` → **`PreconditionNonRemplie`**
  (nouvelle exception, détail serveur conservé) ; les autres erreurs HTTP se
  propagent inchangées.
- Méthode `resoudre_rsc(ids)` : POST `/facturation/rsc`, résolution
  `id_Affaire` → RSC (#282). Modèles `ResolutionRscRequest` /
  `ResultatResolutionRsc` single-sourcés.
- `PreconditionNonRemplie` ré-exportée au **top-level** du paquet, comme les
  trois autres exceptions (`from electricore_client import
  PreconditionNonRemplie`).

## [0.1.0] — 2026-06-23

### Ajouté
- Squelette du paquet `electricore-client` (top-level `electricore_client`),
  distribué séparément du moteur. Dépendances de base **httpx + pydantic**.
- Substrat de transport partagé `_BaseClient` : URL de base, en-tête
  `X-API-Key`, timeout, conversion d'erreur HTTP **503 → `IngestionEnCours`**,
  garde de version de contrat asymétrique (warn si serveur en avance, raise si
  en retard).
- Modèle d'en-têtes de métadonnées `EnTetesMeta` (`contract_version`, `mois`,
  `grain`).
- Méthode `meta_periodes(...)` : flux JSONL typé de `PeriodeMeta` (contrat v3,
  relevés imbriqués ADR-0038), context-manager, métadonnées en en-têtes,
  sans pagination, `.collect()`.
- Méthode `chronologie(...)` : flux JSONL d'une union discriminée
  `LigneChronologie` (`LigneEvenement | LigneReleve | LignePeriodeEnergie`,
  contrat v1), validation `pdl` XOR `rsc` côté client.
- Méthode `turpe_variable(...)` : POST RPC, résultats typés indexés par l'`id`
  opaque ré-émis. Modèles `LigneTurpeVariable` / résultat single-sourcés.
- Extra `[arrow]` : client Arrow historique (`flux/releves/facturation/accise/
  cta` → `pl.DataFrame`) dans `electricore_client.arrow`, polars importé
  paresseusement (la base reste polars-free).
- CI/CD : `release-client.yml` (tags `client-v*`, publication PyPI Trusted
  Publishing / OIDC) + job `test-client` (install isolé, garantie polars-free).
  Conception : ADR-0043.
