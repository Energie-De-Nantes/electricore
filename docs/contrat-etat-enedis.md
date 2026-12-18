---
fraicheur: 2026-12-17
---

# Contrat — état Enedis des contrats

> Contrat d'intégration pour un ERP. Décision : [ADR-0059](adr/0059-etat-enedis-recopie-par-l-erp.md).
> Vocabulaire : [`electricore/core/CONTEXT.md`](https://github.com/Energie-De-Nantes/electricore/blob/main/electricore/core/CONTEXT.md)
> (entrées *État Enedis*, *Point sans contrat*).

`POST /perimetre/etat-enedis` : l'ERP envoie **toutes** ses RSC, electricore rend ce
qu'Enedis en dit, l'ERP **recopie**. Rien n'est comparé, rien n'est mémorisé : ni écart, ni
gravité, ni seuil.

## Requête

```
POST /perimetre/etat-enedis
Content-Type: application/json
X-API-Key: <clé>

{ "rsc": ["RSC-A", "RSC-Z"] }
```

Un seul appel, même pour plusieurs milliers de contrats. Un lot partiel fausserait
`points_sans_contrat`, qui est la différence entre le périmètre en service et ce lot.

Client Python : `ElectricoreClient.etat_enedis(rsc)` → `EtatEnedis`.

## Réponse

```json
{
  "contract_version": 1,
  "contrats": [
    {
      "ref_situation_contractuelle": "RSC-A",
      "connue": true,
      "pdl": "12345678901234",
      "puissance_souscrite_kva": 9.0,
      "date_changement_puissance": "2026-03-05",
      "formule_tarifaire_fournisseur": "hp_hc",
      "date_changement_formule_fournisseur": null,
      "date_entree": "2025-01-10",
      "date_sortie": null,
      "evenement_sortie": null,
      "segment_clientele": "C5",
      "type_compteur": "CCB",
      "num_compteur": "00000000000000",
      "statut_communication": "communicante"
    },
    { "ref_situation_contractuelle": "RSC-Z", "connue": false, "pdl": null, "…": null }
  ],
  "points_sans_contrat": [
    {
      "ref_situation_contractuelle": "RSC-B",
      "pdl": "12345678905678",
      "date_entree": "2026-02-01",
      "evenement_entree": "CFNE",
      "ref_demandeur": "REF-1",
      "code_postal": "00000"
    }
  ],
  "mois": {
    "mois": "2026-11-01",
    "nb_communicants": 412,
    "nb_incalculables": 3,
    "part_incalculable": 0.00728,
    "dernier_releve_r151": "2026-12-17",
    "dernier_releve_r64": "2026-12-01"
  }
}
```

### `contrats` — une ligne par RSC envoyée, dans l'ordre reçu

- **`connue: false`** : Enedis ne connaît pas cette RSC, tous les autres champs sont `null`.
- **Une valeur `null` n'est pas une erreur** : Enedis ne la donne pas, l'ERP garde la sienne.
  Cas courant : `formule_tarifaire_fournisseur` d'un compteur non communicant.
- `formule_tarifaire_fournisseur` vaut `base` ou `hp_hc`. Elle se lit sur les classes de relevé du
  calendrier fournisseur (heures pleines et creuses « semaine / week-end » comprises), jamais
  sur la FTA. Toute autre structure donne `null`.
- `date_changement_*` : dernier passage d'une valeur connue à une autre. L'apparition d'une
  valeur jusque-là absente n'en est pas un.
- `date_entree` est `null` si l'entrée précède les données reçues.
- `date_sortie` est un jour civil demi-ouvert ([ADR-0052](adr/0052-presence-perimetre-spans-rsc-fermeture-code-sortie.md)) :
  la RSC est absente du périmètre **dès** ce jour. `evenement_sortie` : `RES` ou `CFNS`.

### `points_sans_contrat` — RSC en service que l'ERP n'a pas citées

Champs bruts, aucun tri : dans un périmètre partagé, aucun fait Enedis ne sépare les entités.
`ref_demandeur` est celle de l'entrée, **saisie libre** de qui a fait la demande.

### `mois` — le dernier mois révolu est-il facturable ?

`part_incalculable` porte sur les contrats **cités** et communicants ce mois-là (`null` s'il n'y
en a aucun). `dernier_releve_*` : dernière date de relevé reçue par flux, tout périmètre
confondu. Un R64 arrêté au 1er du mois précédent explique une part proche de 1 : il manque un
flux, pas un contrat.

## Données personnelles

Ni nom, ni coordonnées, ni adresse : le seul champ d'adresse est le code postal de
l'installation. La liste des champs servis est fermée par un test.

## Refus

Jamais un état partiel : l'ERP prendrait un contrat manquant pour un fait.

| Cas | Réponse | Client |
|---|---|---|
| Ingestion en cours | `503`, `X-Error-Kind: ingestion-lock` | `IngestionEnCours` (réessayer) |
| Base, table ou colonne absente, aucun C15, dernier mois révolu non calculé | `503`, `X-Error-Kind: precondition` | `PreconditionNonRemplie` |

## Évolution

De nouveaux champs optionnels peuvent apparaître sans changer `contract_version`. Renommage,
suppression ou changement de sens : nouvelle version.
