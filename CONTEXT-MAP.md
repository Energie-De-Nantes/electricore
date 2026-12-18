# Context Map — ElectriCore

ElectriCore est organisé en modules avec leur propre vocabulaire. Le glossaire métier de base vit dans `core` et est référencé par les autres modules ; chaque module ne définit que les termes qui lui sont propres.

## Contextes

- [**electricore/core/**](electricore/core/CONTEXT.md) — Vocabulaire métier ERP-agnostique (acteurs, PDL, RSC en tant que concept Enedis, FTA, cadrans, calendriers distributeur, tarification & taxes, événements C15, affaires SGE (suivi opérationnel), mesures & énergie, santé (vérifications, signalements), concepts pipeline).
- [**electricore/integrations/**](electricore/integrations/) — Adaptateurs vers les ERP et systèmes externes. Premier occupant : [`odoo/`](electricore/integrations/odoo/CONTEXT.md) (modèles `sale.order` / `account.move`, champs `x_*`, rapprochements Odoo ↔ Enedis).
- [**electricore/ingestion/**](electricore/ingestion/CONTEXT.md) — Vocabulaire d'ingestion (flux Enedis, Mode, Job, Scheduler, transformers).
- [**electricore/api/**](electricore/api/CONTEXT.md) — Vocabulaire du service REST (endpoints, services, `/health`).
- [**electricore/bot/**](electricore/bot/CONTEXT.md) — Vocabulaire du bot Telegram (commandes, allowlist, client API).

## Relations

- `core` est la source unique du vocabulaire métier ERP-agnostique (cf. [ADR-0016](docs/adr/0016-core-erp-agnostique.md)) ; les autres modules le référencent plutôt que de redéfinir les mêmes termes.
- `integrations/<erp>` orchestre les rapprochements entre `core` (calculs purs) et l'ERP (Odoo aujourd'hui ; Haulogy, autres demain). N'est jamais importé depuis `core`.
- `ingestion` ingère les flux Enedis dans DuckDB, consommés par `core`.
- `api` expose `core` (calculs) et `integrations/<erp>` (orchestrations), et orchestre `ingestion` (déclenchements + jobs).
- `bot` consomme `api` exclusivement (pas d'accès direct à `core` ni à `ingestion` ni à `integrations`).
- Trois accès externes passent par `api` + `electricore-client` : le **module Odoo** (l'ERP tire les données), les **Notebooks** (`electricore-notebooks`, marimo `run` sur poste, orienté dev) et le **Kiosque** (`electricore-kiosque`, apps marimo hébergées, lecture seule, process fixes pour néophytes — la clé API est la seule identité, pas de comptes — schéma [`kiosque-principe`](docs/kiosque-principe.png), [source](docs/kiosque-principe.excalidraw)).

Les ADRs structurants sont au niveau racine dans [docs/adr/](docs/adr/) ; aucun ADR par contexte pour l'instant.
