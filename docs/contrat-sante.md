---
fraicheur: 2026-12-18
---

# Contrat — santé : les signalements

> Contrat d'intégration pour un ERP ou un outil de suivi. Décision : [ADR-0060](adr/0060-signalements-faits-sans-gravite-ni-memoire.md).
> Vocabulaire : [`electricore/core/CONTEXT.md`](https://github.com/Energie-De-Nantes/electricore/blob/main/electricore/core/CONTEXT.md)
> (section *Santé*).

`GET /sante` rend les *signalements* du mois : des faits, sans gravité ni mémoire. Tout est
recalculé à l'appel. Le lecteur trie : retenir une facture, alerter, ignorer. Un code qu'il
ne connaît pas reste un fait à montrer.

## Requête

```
GET /sante?mois=2026-11-01&sujet=contrat_mois&code=borne_manquante
X-API-Key: <clé>
```

| Paramètre | Défaut | Rôle |
|---|---|---|
| `mois` | dernier mois disponible | Un jour du mois voulu (ramené au 1er). |
| `sujet` | tous | Ne garder que ce type de sujet (liste fermée ci-dessous). |
| `code` | tous | Ne garder que ce code. |

Client Python (`electricore-client` ≥ 0.7.0) : `ElectricoreClient.sante(mois, sujet, code)` → `Sante`.

## Réponse

```json
{
  "contract_version": 1,
  "mois": "2026-11-01",
  "signalements": [
    {
      "code": "borne_manquante",
      "sujet": {
        "type": "contrat_mois",
        "ref_situation_contractuelle": "RSC-A",
        "mois": "2026-11-01",
        "pdl": null,
        "flux": null,
        "designation": null
      },
      "mesures": {
        "dates_bornes": ["2026-11-01", "2026-12-01"],
        "dernier_releve_contrat": "2026-10-01",
        "dernier_releve_r64_parc": "2026-12-01",
        "dernier_releve_r151_parc": "2026-12-17"
      }
    }
  ]
}
```

`signalements` vide : rien à signaler. En-tête `X-Contract-Version: 1`.

### Un signalement

- **`code`** : stable, dit quoi.
- **`sujet`** : dit sur quoi. `type` dans une liste fermée : `flux`, `point`, `contrat_mois`,
  `parc`, `referentiel`, `exploitation`. Seuls les champs qui désignent ce type sont remplis
  (`ref_situation_contractuelle` et `mois`, `pdl`, `flux`, ou `designation` pour un job ou une
  taxe) ; les autres valent `null`.
- **`mesures`** : les chiffres mesurés, propres à chaque code.

L'identité d'un signalement est le couple (`code`, `sujet`).

### Codes

| Code | Sujet | `mesures` |
|---|---|---|
| `borne_manquante` | `contrat_mois` | `dates_bornes` : liste triée des bornes de facturation du mois sans relevé (le 1er du mois, le 1er du mois suivant : une ou deux dates) ; `dernier_releve_contrat` : date du dernier relevé de ce contrat (relevé C15 ou borne de facturation appariée, toutes sources), `null` s'il n'en a aucun — depuis quand la donnée manque ; `dernier_releve_r64_parc`, `dernier_releve_r151_parc` : dernière date reçue par flux **sur tout le parc**, pas pour ce contrat, `null` si jamais reçu — un flux en retard ou un relevé qui ne viendra pas. |
| `sequence_manquante` | `flux` | `trous` : liste de `{cle_sequence, sequences}`, le numéro ou la plage d'archives manquants. Un signalement par flux. |
| `classe_sans_cadran` | `flux` | `classes` : liste de `{id_calendrier, classe_temporelle, n_valeurs, n_pdl}`, triée par calendrier puis classe — une classe temporelle **côté distributeur** reçue d'Enedis sans correspondance vers un cadran (seed `correspondance_classe_cadran`, [ADR-0061](adr/0061-mesures-par-classe-temporelle-en-long.md)) : sa valeur n'entre dans aucune colonne `index_*_kwh`. `n_valeurs` : valeurs non vides concernées ; `n_pdl` : PDL distincts. Côté fournisseur non compté (liste ouverte par nature). Un signalement par flux. |
| `job_ingestion_en_echec` | `exploitation` (`designation` : id du job) | `job_id`, `mode`, `date`, `erreur` (fin du message). Perdu au redémarrage de l'API. |
| `taux_perime` | `referentiel` (`designation` : taxe) | `taxe`, `attendu_depuis`, `dernier_start`, `consigne` — mêmes cas que `GET /taxes/peremption`. |

## Sujets hors mois : `mois: null`

Le mois n'est calculé que si l'une des vérifications choisies par les filtres en a besoin.
`exploitation`, `referentiel` et `flux` ne dépendent pas du mois : avec `?sujet=` sur l'un
d'eux, ou un `?code=` d'une vérification qui ne le lit pas (`job_ingestion_en_echec`,
`taux_perime`, `sequence_manquante`…), la réponse porte `mois: null`, et elle vient même sur
une base qui n'a encore aucune période. Il en va de même pour un filtre qui ne choisit aucune
vérification (par exemple `?sujet=point` aujourd'hui) : liste vide, `mois: null`. Sans filtre,
les sujets hors mois sont rendus quel que soit `mois`.

## Refus

Jamais de « rien à signaler » sur un mois qui n'a pas été calculé.

| Cas | Réponse | Client |
|---|---|---|
| Ingestion en cours (base verrouillée) | `503`, `X-Error-Kind: ingestion-lock` | `IngestionEnCours` (réessayer) |
| Aucune période calculée pour le mois (base vide, mois courant, futur ou antérieur aux données), quand les filtres demandent le mois | `503`, `X-Error-Kind: precondition` | `PreconditionNonRemplie` |
| `sujet` hors liste, `mois` mal formé | `422` | — |

## Évolution

Un nouveau code ou de nouvelles mesures n'ouvrent pas de nouvelle version : le lecteur montre
tel quel un code qu'il ne connaît pas. Renommer un code, changer le sens d'une mesure ou la
liste des sujets : nouvelle version.
