"""Surveillance proactive : le bot annonce les signalements de `GET /sante` (#790, ADR-0060).

Le bot reste pur client HTTP et ne calcule rien : il interroge périodiquement `GET /sante`
et pousse dans le chat de notification (`BOT__NOTIFY_CHAT_ID`) chaque signalement nouveau,
une fois (clé : code + sujet) — jobs d'ingestion en échec (#157), taux régulés présumés
périmés (#186), vérifications de donnée. L'amorçage au démarrage est silencieux ; un envoi
raté est retenté au passage suivant.
"""

import asyncio
import logging
from collections import Counter

from electricore.bot.client import ElectriCoreClient
from electricore.bot.format import escape

logger = logging.getLogger(__name__)

# `GET /sante` recalcule le contexte du mois (plusieurs secondes) : 5 min, pas 60 s.
SURVEILLANCE_INTERVAL = 300

_ANNONCES_UNITAIRES = frozenset({"exploitation", "referentiel"})


def _cle(signalement: dict) -> tuple:
    """Identité d'un signalement : (code, sujet) — ADR-0060."""
    return signalement["code"], tuple(sorted(signalement["sujet"].items()))


async def _signalements(client: ElectriCoreClient) -> list[dict] | None:
    """Signalements courants ; `None` si l'API ne répond pas (on retentera au passage suivant)."""
    try:
        return (await client.get_sante())["signalements"]
    except Exception:
        return None


async def amorcer(client: ElectriCoreClient) -> set:
    """Au démarrage : ce qui est déjà signalé est marqué vu, sans annonce."""
    return {_cle(s) for s in await _signalements(client) or []}


def annonce(signalement: dict) -> str:
    """Texte HTML d'un signalement d'exploitation ou de référentiel."""
    m = signalement["mesures"]
    if signalement["code"] == "taux_perime":
        return (
            f"⚠️ Taux régulé présumé périmé : <b>{escape(m['taxe'])}</b> — aucune entrée en vigueur depuis le "
            f"{escape(m['attendu_depuis'])} (dernière connue : {escape(m['dernier_start'])}). "
            "Vérifier la délibération ou la loi de finances qui le fixe, puis mettre à jour le taux."
        )
    if signalement["code"] != "job_ingestion_en_echec":  # code inconnu du bot : le fait brut
        return (
            f"🔎 <code>{escape(signalement['code'])}</code> — {escape(signalement['sujet'].get('designation') or '')}"
        )
    texte = f"🚨 Job d'ingestion <code>{escape(m['mode'])}</code> en échec — <code>{escape(m['job_id'][:8])}</code>"
    if m.get("erreur"):
        texte += f"\n\n<code>{escape(m['erreur'])}</code>"
    return texte


async def verifier_sante(bot, client: ElectriCoreClient, vus: set, chat_id: str) -> None:
    """Une itération : annonce les signalements de `GET /sante` jamais annoncés.

    Un signalement disparu est oublié : s'il revient, il est ré-annoncé.
    """
    signalements = await _signalements(client)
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


async def boucle_surveillance(bot, chat_id: str) -> None:
    """Boucle infinie de surveillance (annulée au shutdown via tasks)."""
    client = ElectriCoreClient()
    vus = await amorcer(client)
    logger.info("Surveillance des signalements active (chat %s)", chat_id)
    while True:
        await asyncio.sleep(SURVEILLANCE_INTERVAL)
        await verifier_sante(bot, client, vus, chat_id)
