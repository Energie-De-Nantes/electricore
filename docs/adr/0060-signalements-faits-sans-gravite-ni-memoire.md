# ADR-0060 — Les signalements : des faits sans gravité ni mémoire

## Statut

Accepté (grill du 18/12/2026), amendé le 20/12/2026 — voir « Amendements ».

## Contexte

Les vérifications existent déjà, dispersées : trous de séquence dans une vue DuckDB sans sortie, job
d'ingestion en échec et taux périmé dans le bot, anomalie de communication recalculée par l'ERP, index
de fin de mois manquant à faire (#766). Chaque vérification nouvelle demande un champ de plus dans le
contrat d'échange et du code de plus dans l'ERP.

## Décision

**Une seule forme : le signalement.** Une *vérification* rend une liste de *signalements*, vide quand
il n'y a rien à dire. Un signalement porte un code stable, un sujet (flux, point, contrat sur un mois,
parc, référentiel, exploitation) et les chiffres mesurés. Son identité est le couple (code, sujet).

1. **Pas de gravité.** ElectriCore dit le fait, le lecteur trie : l'ERP range chaque code en raison
   (retient la facture) ou en alerte ; un code qu'il ne connaît pas s'affiche en alerte.
2. **Pas de mémoire.** Tout est recalculé à chaque appel, depuis DuckDB, les taux versionnés et le
   registre des jobs. « Depuis quand » est un chiffre mesuré quand la donnée le donne. « Déjà vu »
   appartient au lecteur (l'ERP signe, le bot retient ce qu'il a annoncé).
3. **Hors `source_hash`.** Les signalements d'un contrat voyagent dans sa méta-période (tableau
   `signalements`), exclus de l'empreinte. L'ERP remplace le tableau à chaque tirage, sans condition.
4. **Un sixième rôle dans `core/`** (amende [ADR-0019](0019-roles-loaders-pipelines-builds-integrations.md)) :
   `core/sante/` porte le type, les vérifications de donnée (pures) et leur liste. Les vérifications
   d'exploitation lisent le registre des jobs : elles vivent dans `api/services/`, qui assemble le tout.
5. **Quatre lecteurs** : `GET /sante`, les méta-périodes, le bot, le Kiosque. Les trois derniers ne
   calculent rien.

Les états `qualite` et `statut_communication` ne sont pas des signalements : ils restent des champs.

## Alternatives écartées

- **Un résultat par vérification et par sujet** (sain, signalé, non vérifiable). L'ERP saurait ce qui a
  été vérifié, mais le volume est le parc multiplié par les vérifications. « Non vérifiable » sera un
  signalement comme un autre le jour où il compte.
- **Une gravité conseillée par ElectriCore.** Une vérification bloquante serait effective sans attendre
  l'ERP, mais ElectriCore porterait un jugement de tri ([ADR-0059](0059-etat-enedis-recopie-par-l-erp.md)
  le lui retire), et un second ERP trierait autrement.
- **Un journal des signalements.** Donne l'historique et « depuis quand » partout, mais ElectriCore
  écrirait pendant ses lectures et devrait purger.
- **Les signalements dans `source_hash`.** Un seul mécanisme, mais livrer une vérification ou régler un
  seuil changerait l'empreinte de périodes déjà facturées : l'ERP y lirait une dérive à régulariser.
- **Borner la santé à la donnée Enedis.** Plus pur (tout se recalcule depuis la base), mais deux
  endroits où regarder.

## Conséquences

- Une vérification qui devrait retenir une facture ne retient rien tant que l'ERP n'a pas rangé son
  code. Le délai se gère par la release de l'ERP qui suit.
- Après un redémarrage de l'API, un job en échec d'avant n'est plus signalé (registre en mémoire).
- Ajouter une vérification ne touche ni au contrat d'échange ni à l'ERP.
- L'ERP doit écrire `signalements` même quand `source_hash` n'a pas bougé.

## Amendements

### 20/12/2026 — toutes les vérifications dans `core/sante/` (#833)

Amende le §4. Les vérifications d'exploitation (`job_ingestion_en_echec`, `taux_perime`) vivent
désormais dans `core/sante/`, comme pures, avec les vérifications de donnée, dans une liste unique.
La raison donnée au §4, « elles lisent le registre des jobs », tombe dès que ce qu'une vérification
lit lui est fourni : chacune déclare ce qu'elle lit et le type de sujet sur lequel elle porte, et
`api/services/` lit ce qu'elle déclare, derrière un seul point de lecture, puis joue le catalogue. Le registre
des jobs reste privé au service d'ingestion de l'API, qui rend ses exécutions en échec par une
fonction publique. Amende aussi l'addendum « Sixième rôle » d'[ADR-0019](0019-roles-loaders-pipelines-builds-integrations.md).

Le fond ne change pas : pas de gravité, pas de mémoire, hors `source_hash`.
