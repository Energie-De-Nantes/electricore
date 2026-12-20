# Bot Telegram ElectriCore

UI opérationnelle d'ElectriCore ([ADR-0010](../../docs/adr/0010-bot-telegram-ui-operationnelle.md)) :
pilotage de l'ingestion, exports, taxes et contrôles pré-facturation depuis Telegram.
Pur client HTTP de l'[API](../api/README.md) — aucune logique métier
(garde-fou : [tests/architecture/test_bot_topology.py](../../tests/architecture/test_bot_topology.py)).

Vocabulaire : [CONTEXT.md](CONTEXT.md). Décision de surface : [ADR-0022](../../docs/adr/0022-surface-bot-domaines-hybrides.md).

## Surface de commandes

Sept **domaines** métier + l'aide. Un domaine à clavier invoqué **sans argument ouvre un
clavier inline** (découvrable, zéro syntaxe) ; **avec arguments, il agit directement**
(raccourci power-user). `/sante` n'a pas de clavier : il répond directement. Le menu natif Telegram (☰) est publié au démarrage et
adapté à l'instance.

| Domaine | Clavier | Raccourcis |
|---|---|---|
| `/ingestion` | All · Test · Rebuild · Flux… · Resync · Statut | `/ingestion rebuild`, `/ingestion r151 c15`, `/ingestion statut` |
| `/flux` | tables avec descriptions, 📊 stats · 📥 export | `/flux stats c15`, `/flux export r151` |
| `/perimetre` | 📥 Entrées · 📤 Sorties (C15) · 🔢 PDL périmètre (M023) · 🗂 Affaires | `/perimetre entrees`, `/perimetre pdls`, `/perimetre affaires` |
| `/taxes` | Accise ⁽ᵉʳᵖ⁾ · CTA (déclaration parc entier, ADR-0058) → trimestre (4 derniers + toutes périodes terminées) | `/taxes accise 2025-T1`, `/taxes cta` |
| `/facturation` ⁽ᵉʳᵖ⁾ | Documents (choix du mois) · Check Odoo | `/facturation documents 2026-05-01`, `/facturation check` |
| `/provision` | estimation de provision d'un lissé par PDL (kWh) | `/provision 12345678901234` |
| `/sante` | — (répond directement) : signalements du mois résumés par code (ADR-0060) | `/sante` |
| `/start`, `/help` | — | annonce l'instance servie et la surface |

⁽ᵉʳᵖ⁾ masqué du menu et dégradé proprement quand aucun ERP n'est configuré
(`is_odoo_configured`, cf. ADR-0016). Un domaine entier se garde par `@require_odoo` ;
quand une seule action dépend de l'ERP (l'accise dans `/taxes`, la CTA s'en passe —
ADR-0058), le handler masque son bouton et la refuse lui-même.

Comportements notables :

- **`resync` exige une confirmation à deux taps** (purge l'état incrémental dlt et
  re-télécharge tout le SFTP) — y compris en raccourci texte.
- **Suivi de job par édition** : le message de lancement d'ingestion s'édite
  (`⏳ running` → `✅ completed` / `❌ failed` + sortie), pas de second message.
- **`reset` est retiré** de la surface (déprécié côté runner, alias de `resync`).
- Les exports partent en **documents XLSX** dans le chat.

## Santé et alertes proactives

`/sante` lit `GET /sante` ([ADR-0060](../../docs/adr/0060-signalements-faits-sans-gravite-ni-memoire.md))
et résume les signalements du mois **par code**, avec leur compte ; le bot ne calcule
rien. Les bornes manquantes (`borne_manquante`) sont groupées par date de borne (un contrat
aux deux bornes manquantes compte dans les deux groupes) : un groupe de **10 contrats ou plus**
à la même date est un flux du mois pas encore reçu (compte + dernières dates R64/R151 reçues
sur le parc) ; en deçà, les contrats sont listés (cas isolés), avec la date de leur dernier
relevé. Les classes sans cadran (`classe_sans_cadran`, ADR-0061) sont listées par flux :
calendrier, classe, nombre de valeurs et de PDL. Un code que le bot ne connaît pas s'affiche quand même (code + compte).
Fonctionne sans ERP.

Si `BOT__NOTIFY_CHAT_ID` est défini, le bot interroge `GET /sante` à **deux cadences** et
annonce chaque signalement nouveau **une fois**, puis de nouveau si ses mesures changent (un
flux qui gagne un trou, un taux dont le jalon manqué avance). Exception : une borne manquante
n'est pas ré-annoncée quand seules ses dates de dernier relevé bougent, ni une classe sans
cadran quand seuls ses comptes grossissent (seule une nouvelle classe la ré-annonce).

- **exploitation et référentiel, toutes les 60 s** (`?sujet=exploitation`, `?sujet=referentiel` :
  l'API répond sans calculer le mois, même sur une base sans période) — un message chacun :
  🚨 job d'ingestion en échec (mode, id court, fin de l'erreur), **y compris ceux lancés par
  le scheduler** (supercronic) ; ⚠️ taux régulé présumé périmé (taxe, jalon manqué, dernière
  entrée en vigueur, consigne propre à la taxe — heuristiques d'ADR-0024, warning seulement) ;
- **donnée (bornes manquantes…), toutes les heures** (appel complet, qui recalcule le contexte
  du mois en plusieurs secondes) — un seul récapitulatif par passage (compte par code, renvoi
  vers `/sante`) : à l'arrivée d'un mois, des dizaines de bornes apparaissent d'un coup.

Au démarrage, ce qui est déjà signalé est marqué vu sans annonce. Un envoi raté est
retenté au passage suivant. Un signalement disparu puis revenu est ré-annoncé (un taux
mis à jour puis de nouveau périmé l'année suivante). Vide = désactivé.

## Configuration

| variable | rôle |
|---|---|
| `BOT__TOKEN` | token BotFather ; vide = bot non démarré |
| `BOT__ALLOWED_USERS` | allowlist d'IDs Telegram (virgules) — obligatoire |
| `BOT__NOTIFY_CHAT_ID` | chat des alertes proactives ; vide = désactivé |
| `API_BASE_URL` | URL de l'API appelée par le bot (défaut `http://localhost:8001`) |
| `INSTANCE_SLUG` | slug de l'instance, annoncé par `/start` (ADR-0015) |

Convention de nommage : un bot par instance, `@<slug>_electricore_bot`
(ex. `@edn_electricore_bot`).

Le bot démarre dans le **process de l'API** (lifespan FastAPI) dès que
`BOT__TOKEN` est défini — en local :

```bash
uv run uvicorn electricore.api.main:app --port 8001
```

(le port doit correspondre à `API_BASE_URL`, sinon les commandes échouent en
« connexion refusée »).

## Architecture

```
bot/
├── app.py             # assemblage : build_application, menu natif, surveillance
├── auth.py            # @require_allowed (allowlist), @require_odoo (no-ERP)
├── client.py          # client HTTP async vers l'API (X-API-Key)
├── format.py          # rendu HTML (escape) — parse_mode=HTML partout
├── livraison.py       # primitives etape()/envoyer_document() — remise d'un livrable (#174)
├── surveillance.py    # alertes proactives (GET /sante à deux cadences, une annonce par signalement)
├── tasks.py           # tâches de fond (annulées au shutdown)
└── handlers/          # un module par domaine de commande
    ├── start.py       # /start, /help — COMMANDES = source de vérité de la surface
    ├── ingestion.py
    ├── flux.py
    ├── perimetre.py
    ├── taxes.py
    ├── facturation.py
    ├── provision.py   # /provision — estimation de provision d'un lissé par PDL (#487, ADR-0048)
    └── sante.py       # /sante — signalements du mois résumés par code (#790, ADR-0060)
```

Un seul poller Telegram par token : pour tester en local avec le token de prod,
arrêter d'abord le conteneur `api` de la prod (`docker compose stop api`) — ou
utiliser un bot de dev dédié.
