---
fraicheur: 2026-12-18
---

# Contrat — endpoint de lecture des méta-périodes

> Contrat d'intégration pour le consommateur (addon `souscriptions_odoo`).
> Décision et justifications : [ADR-0027](adr/0027-endpoint-lecture-meta-periodes-odoo-tire.md).
> Vocabulaire : [`electricore/core/CONTEXT.md`](https://github.com/Energie-De-Nantes/electricore/blob/main/electricore/core/CONTEXT.md) (entrées *Méta-période mensuelle*, *Accise physique vs Accise de déclaration*).

`GET /facturation/meta-periodes` expose les **méta-périodes mensuelles** d'electricore :
des quantités physiques et des montants réseau **non valorisés aux prix fournisseur**.
Odoo **tire** ce flux et construit/upsert ses `souscription.periode`. electricore reste
**read-only** vis-à-vis d'Odoo ([ADR-0012](adr/0012-api-read-only-odoo.md)) et **n'écrit
jamais**.

## Requête

```
GET /facturation/meta-periodes?mois=YYYY-MM-DD&rsc=RSC-A&rsc=RSC-B&limit=500&offset=0
```

| Param | Défaut | Description |
|---|---|---|
| `mois` | dernier mois disponible | Mois cible, format `YYYY-MM-DD` (1er du mois). |
| `rsc` | — | Filtre, **répétable** : une ou plusieurs `ref_situation_contractuelle`. |
| `limit` | `500` (max `2000`) | Pagination — nombre de lignes. |
| `offset` | `0` | Pagination — lignes ignorées. |

**Auth :** header `X-API-Key` (obligatoire ; `401` sinon).

## Réponse (enveloppe JSON)

```json
{
  "mois": "2025-03-01",
  "contract_version": 3,
  "filters": { "rsc": ["RSC-A"] },
  "pagination": { "limit": 500, "offset": 0, "returned": 2, "total": 2 },
  "data": [
    {
      "ref_situation_contractuelle": "RSC-A",
      "pdl": "12345678901234",
      "mois_annee": "2025-03",
      "debut": "2025-03-01T00:00:00+01:00",
      "fin": "2025-04-01T00:00:00+02:00",
      "nb_jours": 31,
      "puissance_moyenne_kva": 6.0,
      "formule_tarifaire_acheminement": "BTINFCUST",
      "formule_tarifaire_fournisseur": "hp_hc",
      "date_changement_formule_fournisseur": null,
      "nouvelle_formule_tarifaire_fournisseur": null,
      "energie_base_kwh": null,
      "energie_hp_kwh": 312.4,
      "energie_hc_kwh": 145.2,
      "ventilation_hp_hc_complete": true,
      "turpe_fixe_eur": 9.13,
      "turpe_variable_eur": 18.40,
      "cta_eur": 19.18,
      "taux_accise_eur_mwh": 33.7,
      "has_changement": false,
      "qualite": "réelle",
      "statut_communication": "communicante",
      "releves_utilises": [
        {
          "releve_id": "a1b2c3d4e5f60718",
          "date_releve": "2025-03-01T00:00:00+01:00",
          "nature_index": "réel",
          "origine_releve": "périodique",
          "famille_cadrans": "hp_hc",
          "index_hp_kwh": 1000,
          "index_hc_kwh": 500
        },
        {
          "releve_id": "99aabbccddeeff00",
          "date_releve": "2025-04-01T00:00:00+02:00",
          "nature_index": "réel",
          "origine_releve": "événementiel",
          "evenement": "MCT",
          "famille_cadrans": "hp_hc",
          "index_hp_kwh": 1312,
          "index_hc_kwh": 645
        }
      ],
      "signalements": [],
      "source_hash": "9f2b1c7d4e5a6b08"
    }
  ]
}
```

### Enveloppe

| Champ | Type | Rôle |
|---|---|---|
| `mois` | `str` `YYYY-MM-DD` | Mois effectivement résolu (utile quand la requête omet `mois`). |
| `contract_version` | `int` | Version du contrat. `3` aujourd'hui (bloc `releves_utilises` ajouté, ADR-0038). À asserter côté consommateur. |
| `filters` | `obj \| null` | Écho des filtres appliqués (`rsc`). |
| `pagination` | `obj` | `limit`, `offset`, `returned` (lignes de cette page), `total` (lignes du mois). |
| `data` | `array` | Les méta-périodes. |

### Ligne `data` (schéma figé v3)

Grain : **une ligne par `(ref_situation_contractuelle, debut, fin)`** — c'est la clé
d'upsert recommandée côté Odoo. Pas par PDL : un PDL qui change de RSC en cours de mois
porte deux lignes.

| Champ | Type | Unité | Null ? | Rôle |
|---|---|---|---|---|
| `ref_situation_contractuelle` | `str` | — | non | **Clé d'articulation.** |
| `pdl` | `str` | — | non | Attribut d'affichage. |
| `mois_annee` | `str` `YYYY-MM` | — | non | Clé mensuelle calculable/triable. |
| `debut` | `str` ISO8601 (Europe/Paris) | — | non | Borne de période (clé d'upsert). |
| `fin` | `str` ISO8601 (Europe/Paris) | — | non | Borne de période (clé d'upsert). |
| `nb_jours` | `int` | jours | non | Quantité (part fixe). |
| `puissance_moyenne_kva` | `float` | kVA | non | Quantité (pondérée par les jours). |
| `formule_tarifaire_acheminement` | `str` | — | non | FTA — informatif (contrôle de cohérence). |
| `formule_tarifaire_fournisseur` | `str` | — | **oui** | Formule **au premier jour de la période** (le 1er, ou l'entrée) : `base` / `hp_hc`. C'est celle du mois entier ([ADR-0059](adr/0059-etat-enedis-recopie-par-l-erp.md)). `null` si Enedis ne la donne pas : l'ERP garde la sienne. |
| `date_changement_formule_fournisseur` | `str` `YYYY-MM-DD` | — | **oui** | Dernier changement de formule **en cours de période**. Un changement daté du 1er vaut pour tout le mois et n'apparaît pas ici. |
| `nouvelle_formule_tarifaire_fournisseur` | `str` | — | **oui** | Formule après ce changement ; elle joue le mois suivant. |
| `energie_base_kwh` | `float` | kWh | **oui** | Quantité énergie cadran Base (`null` si non applicable). |
| `energie_hp_kwh` | `float` | kWh | **oui** | Quantité énergie cadran HP. |
| `energie_hc_kwh` | `float` | kWh | **oui** | Quantité énergie cadran HC. |
| `energie_pointe_kwh` | `float` | kWh | **oui** | Quantité énergie cadran Pointe (options C4/HTA « avec pointe », [ADR-0061](adr/0061-mesures-par-classe-temporelle-en-long.md)). Hors HP/HC, comprise dans la Base. `null` sans pointe (tout C5). Son ajout a changé **une fois** toutes les empreintes `source_hash`, colonne nulle comprise ([#819](https://github.com/Energie-De-Nantes/electricore/issues/819)). |
| `ventilation_hp_hc_complete` | `bool` | — | **oui** | `false` : sur une partie du mois, le compteur n'a compté qu'en Base. `energie_hp_kwh` et `energie_hc_kwh` ne couvrent alors pas tout le mois ; `energie_base_kwh`, si. Sans objet pour un contrat Base. `null` si le mois est incalculable. |
| `turpe_fixe_eur` | `float` | € | non | **Montant final** (réseau). |
| `turpe_variable_eur` | `float` | € | non | **Montant final** (réseau). |
| `cta_eur` | `float` | € | non | **Montant final** (assiette = `turpe_fixe_eur`, possédée par electricore). |
| `taux_accise_eur_mwh` | `float` | €/MWh | non | **Taux** standard en vigueur. *Pas de montant* : Odoo calcule l'accise facturée. |
| `has_changement` | `bool` | — | non | Changement (puissance/énergie) en cours de mois. |
| `qualite` | `str` | — | **oui** | Qualité de l'énergie du mois (ADR-0033), rollup *pire-gagne* : `réelle` / `estimée` / `incalculable`. |
| `statut_communication` | `str` | — | **oui** | Voie de communication du mois (ADR-0036) : `communicante` / `non_communicante`. |
| `releves_utilises` | `array` | — | non | **Trace d'index légale** (ADR-0038) : relevés bornant le mois (cf. *Relevés utilisés*). `[]` si `qualite = incalculable`. |
| `signalements` | `array` | — | non | Signalements dont le sujet est ce contrat sur ce mois (cf. *Signalements*). `[]` quand rien. **Hors `source_hash`.** |
| `source_hash` | `str` (hex) | — | non | Empreinte de contenu de la ligne **et de `releves_utilises`** (cf. *Upsert non destructif*). |

#### Bloc imbriqué `releves_utilises` (trace d'index légale, ADR-0038)

La *Traçabilité des index* exigée par la loi : les relevés effectivement consommés par le
calcul d'énergie qui **bornent** le mois, qu'Odoo tire et stocke (copie de travail sur
`souscription.periode`, gel légal au posting de `account.move`).

Chaque entrée du tableau :

| Champ | Type | Null ? | Rôle |
|---|---|---|---|
| `releve_id` | `str` (hex 16) | non | **Identité de relevé** (clé métier, ADR-0028) = *handle de reprise* d'une régularisation (#191). |
| `date_releve` | `str` ISO8601 (Europe/Paris) | non | Date du relevé. |
| `nature_index` | `str` | non | Mention légale : `réel` / `estimé` / `corrigé`. |
| `origine_releve` | `str` | non | Origine du relevé : `périodique` (télérelevé automatique R151/R64) ou `événementiel` (relevé pris à un événement contractuel C15). |
| `evenement` | `str` | — | **Présent uniquement si `origine_releve = événementiel`** : code C15 `Nature_Evenement` qui a déclenché le relevé (ex. `MCT` = modification contractuelle / changement, `MES` = mise en service, `RES` = résiliation). Clé absente pour un relevé périodique. |
| `famille_cadrans` | `str` | — | **Calendrier de comptage de CE relevé** (#603) : `base` / `hp_hc` / `4_cadrans` — cf. glossaire *Famille de cadrans*. Grain **relevé**, pas période : un changement de compteur en cours de mois donne deux relevés de familles différentes dans le même tableau. Clé **absente** si le calendrier est inconnu ou `null` (Odoo garde son inférence en repli). À ne pas confondre avec la FTA (structure acheminement/TURPE, par période). |
| `index_<cadran>_kwh` | `int` | — | **Registres réels** (kWh) du relevé, pour les 8 cadrans canoniques : `base`, `hp`, `hc` (C5), `hph`/`hch`/`hpb`/`hcb` (4 quadrants C4/Tempo) **et** `pointe` (C4 avec pointe, ADR-0061). **Seuls les registres présents** sur le compteur ressortent (clé non émise sinon) — jamais de cadran agrégé synthétisé (le mart ne pose un index que pour les cadrans réellement portés par le flux). |

**Invariant « vide ssi incalculable ».** `releves_utilises` non vide **⟺**
`qualite ∈ {réelle, estimée}` ; `qualite = incalculable` **⟹** `[]` (plein-ou-rien, miroir
d'ADR-0033/0036 : un mois incalculable n'est pas facturé en réel, donc ne porte aucune
paire d'index à imprimer). Un mois à **MCT** (changement de config mid-mois) porte ses
relevés intermédiaires — le tableau n'est **pas** borné à 2 entrées.

**`source_hash` couvre le tableau.** Toute dérive d'un index **imprimé**, de sa nature, de
son identité **ou de sa `famille_cadrans`** flippe `source_hash` — **même à delta kWh du
mois constant** (reset compteur, correction ±k aux deux bornes, calendrier corrigé
rétroactivement). C'est ce qui rend `source_hash` = *déclencheur* + `releve_id` = *reprise*
fidèle à la promesse de régularisation.

#### Tableau `signalements` (santé, ADR-0060)

Les signalements de `GET /sante` dont le sujet est `contrat_mois` pour **cette RSC et ce
mois**, sous la même forme (`code`, `sujet`, `mesures`). Un signalement est un fait, sans
gravité ni mémoire : l'ERP décide quoi en faire, et un `code` qu'il ne connaît pas reste un
fait à montrer. Premier code : `borne_manquante` (une borne de facturation du mois sans
relevé apparié ; `mesures.dates_bornes`, `dernier_releve_contrat`, `dernier_releve_r64_parc`,
`dernier_releve_r151_parc`, détaillés dans le [contrat santé](contrat-sante.md#codes)).

```json
"signalements": [
  {
    "code": "borne_manquante",
    "sujet": { "type": "contrat_mois", "ref_situation_contractuelle": "RSC-A", "mois": "2025-03-01", "pdl": null, "flux": null, "designation": null },
    "mesures": { "dates_bornes": ["2025-04-01"], "dernier_releve_contrat": "2025-03-01", "dernier_releve_r64_parc": "2025-03-29", "dernier_releve_r151_parc": "2025-03-30" }
  }
]
```

**Hors empreinte.** Le tableau n'entre pas dans `source_hash` : un signalement qui apparaît
ou disparaît ne fait pas croire qu'un fait facturable a changé. Conséquence côté ERP : il
**remplace le tableau à chaque tirage, sans condition**, même quand `source_hash` est
inchangé. Ajout additif : `contract_version` reste `3`.

#### Pourquoi un taux pour l'accise mais des montants pour le reste

Règle (ADR-0027) : *electricore livre le **montant** € quand il possède l'assiette, le
**taux** quand l'ERP la possède.*
- TURPE, CTA → assiette réseau / `turpe_fixe` (electricore) → **montant €**.
- Accise → assiette = le **facturé** (= Σ provisions pour un lissé, quantité Odoo) → **taux seul**.
  Odoo calcule l'**accise facturée** en champ calculé : `taux_accise_eur_mwh × quantité facturée`.

Les **prix fournisseur** (énergie, abonnement) ne sont jamais dans le flux : Odoo applique
ses grilles datées.

## Refus

| Cas | Réponse |
|---|---|
| Ingestion en cours (base verrouillée) | `503`, `X-Error-Kind: ingestion-lock` (réessayer) |
| Base sans aucune période calculée | `503`, `X-Error-Kind: precondition` (#832) |

Un mois demandé sans période sur une base qui en a n'est pas un refus : `data` est vide.

## Invariants

- **Feed = source, pas synchro destructive.** L'upsert Odoo doit être *insert-or-update
  sur les brouillons uniquement, jamais `delete`*, et **ne jamais toucher** une
  `souscription.periode` validée/éditée à la main. electricore ne peut pas écraser de
  donnée Odoo (read-only) ; la garantie est portée par l'upsert.
- **Évolution additive.** De nouvelles colonnes optionnelles peuvent apparaître sans
  bump de `contract_version` — un lecteur tolérant (qui ignore les champs inconnus)
  survit. Renommage/suppression/changement de sémantique ⇒ nouvelle version (`/v2/…`).
- **Déterminisme.** À état DuckDB constant et version electricore constante, le payload
  et chaque `source_hash` sont identiques d'un appel à l'autre.
- **Bord — déplacement des bornes.** `debut`/`fin` font partie de la clé d'upsert, mais
  une **correction de date contractuelle** (entrée/sortie) les déplace : l'ancienne ligne
  devient orpheline. L'upsert Odoo doit réconcilier — p.ex. *delete-orphan* sur
  `(RSC, mois)`, ou clé `(RSC, mois_annee)` pour les périodes tronquées.

## Période partielle ou estimée

Le verdict de qualité porte ce signal (ADR-0033) : une `(RSC, mois)` dont l'énergie n'a
pu être calculée arrive avec `qualite = "incalculable"` ; une énergie reposant sur des
relevés estimés arrive avec `qualite = "estimée"`. Odoo construit alors la
`souscription.periode` comme **brouillon à compléter** par un·e facturiste (cf. ADR-0002
souscriptions_odoo : la Période est un brouillon éditable). Le diagnostic « quel relevé
manque » se fait par drill-down au grain période (hors contrat /meta-periodes).

## Upsert non destructif (mécanisme `source_hash`)

`source_hash` est une empreinte de contenu de la ligne (sha256 tronqué sur **toutes** les
colonnes de quantités/montants/verdicts **et le tableau `releves_utilises`**, ADR-0038). Il
outille un upsert qui préserve le travail humain :

1. Odoo stocke le `source_hash` reçu sur chaque `souscription.periode`.
2. Au re-pull : si le `source_hash` entrant **est identique** → la source n'a pas bougé →
   **ne rien faire** (les éditions manuelles sont préservées sans condition) — sauf
   remplacer `signalements`, hors empreinte et rafraîchi à chaque tirage.
3. Si **différent** et la période est **brouillon** → rafraîchir.
4. Si **différent** et la période est **verrouillée/éditée** → **ne pas écraser**, mais
   signaler la dérive au facturiste (la donnée Enedis a bougé depuis l'édition).

## Accise — découvertes ouvertes (côté valorisation ERP)

La valorisation de l'accise *facturée* vit côté Odoo, mais dépend de deux points non
tranchés (suivis côté electricore) :

- **Assiette accise — comptage réglementaire exact** : [issue #225](https://github.com/Energie-De-Nantes/electricore/issues/225).
- **Catégories de taux accise** (le taux n'est pas uniforme — dérivable du flux Enedis ou
  saisi côté ERP ?) : [issue #226](https://github.com/Energie-De-Nantes/electricore/issues/226).
  Tant que non tranché, l'endpoint livre le **taux standard**.

## Hors périmètre v1

- **C4 / 4 cadrans réseau** : les **quantités d'énergie** de la méta-période restent C5
  (`energie_base`/`hp`/`hc`, une puissance). Le détail 4 cadrans + 4 puissances existe en
  amont et sera exposé en **colonnes additionnelles** (sans rupture) le jour où un C4 entre
  au périmètre. *Exception* : le bloc `releves_utilises` porte déjà les **registres d'index**
  des 8 cadrans réels (les 4 quadrants C4/Tempo et la pointe compris) — l'index imprimé est légal quel
  que soit le compteur.
- **`accise_eur`** : non exposé (cf. règle taux vs montant ci-dessus).
