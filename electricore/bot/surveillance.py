"""Surveillance proactive : le bot annonce les signalements de `GET /sante` (#790, ADR-0060).

Le bot reste pur client HTTP et ne calcule rien : il interroge `GET /sante` à deux cadences
et pousse dans le chat de notification (`BOT__NOTIFY_CHAT_ID`) chaque signalement nouveau,
une fois, puis de nouveau si ses mesures changent (sauf `contrat_mois` et `classe_sans_cadran`, voir `_cle`). Lecture rapide (`lire_exploitation`) : jobs d'ingestion en
échec (#157), taux régulés présumés périmés (#186), sans calcul du mois. Lecture lente
(`lire_donnee`) : vérifications de donnée, en un récapitulatif. L'amorçage au démarrage est
silencieux ; un envoi raté est retenté au passage suivant.
"""

import asyncio
import json
import logging
from collections import Counter

from electricore.bot.client import ElectriCoreClient
from electricore.bot.format import escape

logger = logging.getLogger(__name__)

# Deux cadences : les sujets légers (jobs, taux) ne coûtent rien → 60 s ; l'appel complet
# recalcule le contexte du mois (plusieurs secondes) et la donnée bouge à l'ingestion → 1 h.
INTERVALLE_EXPLOITATION = 60
INTERVALLE_DONNEE = 3600

_CONSIGNE_PAR_DEFAUT = "vérifier la délibération ou la loi de finances qui le fixe, puis mettre à jour le taux"

_ANNONCES_UNITAIRES = frozenset({"exploitation", "referentiel"})


def _cle(signalement: dict) -> tuple:
    """Ce qui a été annoncé : (code, sujet, mesures), pour ré-annoncer un changement réel.

    Sauf `contrat_mois` : (code, sujet) seul, ses mesures portent les dates de dernier relevé,
    qui bougent chaque jour. Et `classe_sans_cadran` : ses comptes grossissent à chaque relevé
    reçu, seules ses (calendrier, classe) comptent.
    """
    cle = signalement["code"], tuple(sorted(signalement["sujet"].items()))
    if signalement["sujet"]["type"] == "contrat_mois":
        return cle
    if signalement["code"] == "classe_sans_cadran":
        return (
            *cle,
            tuple(sorted((c["id_calendrier"], c["classe_temporelle"]) for c in signalement["mesures"]["classes"])),
        )
    return (*cle, json.dumps(signalement["mesures"], sort_keys=True, default=str))


async def lire_exploitation(client: ElectriCoreClient) -> list[dict]:
    """Sujets légers (exploitation, référentiel) : rendus sans calcul du mois, même sans période."""
    return [s for sujet in sorted(_ANNONCES_UNITAIRES) for s in (await client.get_sante(sujet=sujet))["signalements"]]


async def lire_donnee(client: ElectriCoreClient) -> list[dict]:
    """Signalements de donnée : appel complet (contexte du mois), sujets légers écartés."""
    return [s for s in (await client.get_sante())["signalements"] if s["sujet"]["type"] not in _ANNONCES_UNITAIRES]


async def _signalements(lire, client: ElectriCoreClient) -> list[dict] | None:
    """Signalements courants ; `None` si l'API ne répond pas (on retentera au passage suivant)."""
    try:
        return await lire(client)
    except Exception:
        return None


async def amorcer(lire, client: ElectriCoreClient) -> set:
    """Au démarrage : ce qui est déjà signalé est marqué vu, sans annonce."""
    return {_cle(s) for s in await _signalements(lire, client) or []}


def annonce(signalement: dict) -> str:
    """Texte HTML d'un signalement d'exploitation ou de référentiel."""
    m = signalement["mesures"]
    if signalement["code"] == "taux_perime":
        return (
            f"⚠️ Taux régulé présumé périmé : <b>{escape(m['taxe'])}</b> — aucune entrée en vigueur depuis le "
            f"{escape(m['attendu_depuis'])} (dernière connue : {escape(m['dernier_start'])}) — "
            f"{escape(m.get('consigne') or _CONSIGNE_PAR_DEFAUT)}"
        )
    if signalement["code"] != "job_ingestion_en_echec":  # code inconnu du bot : le fait brut
        return (
            f"🔎 <code>{escape(signalement['code'])}</code> — {escape(signalement['sujet'].get('designation') or '')}"
        )
    texte = f"🚨 Job d'ingestion <code>{escape(m['mode'])}</code> en échec — <code>{escape(m['job_id'][:8])}</code>"
    if m.get("erreur"):
        texte += f"\n\n<code>{escape(m['erreur'])}</code>"
    return texte


async def verifier(lire, bot, client: ElectriCoreClient, vus: set, chat_id: str) -> None:
    """Une itération : annonce les signalements lus par `lire` jamais annoncés.

    Un signalement disparu est oublié : s'il revient, il est ré-annoncé. Chaque lecture a
    son propre `vus` (lectures disjointes) : l'une n'efface pas les clés de l'autre.
    """
    signalements = await _signalements(lire, client)
    if signalements is None:
        return
    vus &= {_cle(s) for s in signalements}
    nouveaux = [s for s in signalements if _cle(s) not in vus]
    # Exploitation et référentiel : un message chacun. Le reste (donnée) arrive par vagues
    # (des dizaines de bornes manquantes à l'arrivée d'un mois) : un récapitulatif par passage.
    unitaires = [s for s in nouveaux if s["sujet"]["type"] in _ANNONCES_UNITAIRES]
    donnee = [s for s in nouveaux if s["sujet"]["type"] not in _ANNONCES_UNITAIRES]
    messages = [(annonce(s), [s]) for s in unitaires]
    if donnee:
        comptes = Counter(s["code"] for s in donnee)
        lignes = [f"• <code>{escape(code)}</code> : {n}" for code, n in sorted(comptes.items())]
        messages.append(("🔎 Nouveaux signalements :\n" + "\n".join(lignes) + "\n\nDétail : /sante", donnee))
    for texte, lot in messages:
        try:
            await bot.send_message(chat_id=chat_id, text=texte, parse_mode="HTML")
        except Exception:
            logger.exception("Échec d'envoi d'un signalement")  # retenté au passage suivant
            continue
        vus.update(_cle(s) for s in lot)


async def boucle_surveillance(bot, chat_id: str, lire, intervalle: int) -> None:
    """Boucle infinie d'une lecture (annulée au shutdown via tasks)."""
    client = ElectriCoreClient()
    vus = await amorcer(lire, client)
    logger.info("Surveillance %s active (chat %s, %d s)", lire.__name__, chat_id, intervalle)
    while True:
        await asyncio.sleep(intervalle)
        await verifier(lire, bot, client, vus, chat_id)
