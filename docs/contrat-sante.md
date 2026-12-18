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
      "mesures": { "date_borne": "2026-12-01", "dernier_releve_r64": "2026-11-20", "dernier_releve_r151": "2026-11-28" }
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
| `borne_manquante` | `contrat_mois` | `date_borne` : borne de facturation du mois sans relevé (la première si les deux manquent) ; `dernier_releve_r64`, `dernier_releve_r151` : dernière date reçue par flux, `null` si jamais reçu. |
| `sequence_manquante` | `flux` | `trous` : liste de `{cle_sequence, sequences}`, le numéro ou la plage d'archives manquants. Un signalement par flux. |
| `job_ingestion_en_echec` | `exploitation` (`designation` : id du job) | `job_id`, `mode`, `date`, `erreur` (fin du message). Perdu au redémarrage de l'API. |
| `taux_perime` | `referentiel` (`designation` : taxe) | `taxe`, `attendu_depuis`, `dernier_start`, `consigne` — mêmes cas que `GET /taxes/peremption`. |

## Sujets hors mois : `mois: null`

`exploitation`, `referentiel` et `flux` ne dépendent pas du mois. Avec `?sujet=` sur l'un
d'eux, le mois n'est pas calculé : la réponse porte `mois: null`, et elle vient même sur une
base qui n'a encore aucune période. Sans filtre, ils sont rendus quel que soit `mois`.

## Refus

Jamais de « rien à signaler » sur un mois qui n'a pas été calculé.

| Cas | Réponse | Client |
|---|---|---|
| Ingestion en cours (base verrouillée) | `503`, `X-Error-Kind: ingestion-lock` | `IngestionEnCours` (réessayer) |
| Aucune période calculée pour le mois (base vide, mois courant, futur ou antérieur aux données) | `503`, `X-Error-Kind: precondition` | `PreconditionNonRemplie` |
| `sujet` hors liste, `mois` mal formé | `422` | — |

## Évolution

Un nouveau code ou de nouvelles mesures n'ouvrent pas de nouvelle version : le lecteur montre
tel quel un code qu'il ne connaît pas. Renommer un code, changer le sens d'une mesure ou la
liste des sujets : nouvelle version.
