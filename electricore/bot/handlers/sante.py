"""Domaine `/sante` : les signalements du mois, résumés par code (#790, ADR-0060).

Le bot ne calcule rien : il lit `GET /sante` et met en forme. ERP-agnostique : pas de
`@require_odoo`.
"""

from itertools import groupby

from telegram import Update
from telegram.ext import ContextTypes

from electricore.bot.auth import require_allowed
from electricore.bot.client import ElectriCoreClient
from electricore.bot.format import escape

# Au-delà, un groupe de bornes manquantes à la même date est un flux du mois pas encore
# reçu : on le résume. En deçà, ce sont des cas isolés : on les liste.
SEUIL_GROUPE = 10
# Trous listés par flux ; au-delà, un compte.
TROUS_AFFICHES = 3


def _par(cle, elements):
    return groupby(sorted(elements, key=cle), key=cle)


def _designation(sujet: dict) -> str:
    """Ce qui désigne le sujet, quel que soit son type."""
    champs = ("designation", "ref_situation_contractuelle", "pdl", "flux")
    return next((sujet[c] for c in champs if sujet.get(c)), sujet["type"])


def _contrat(s: dict) -> str:
    dernier = s["mesures"]["dernier_releve_contrat"]
    rsc = f"<code>{escape(s['sujet']['ref_situation_contractuelle'])}</code>"
    return f"{rsc} (dernier relevé {escape(dernier)})" if dernier else rsc


def _bornes_manquantes(groupe: list[dict]) -> list[str]:
    """Groupées par date de borne : un contrat aux deux bornes manquantes compte dans les deux groupes."""
    lignes = []
    par_borne = [(date, s) for s in groupe for date in s["mesures"]["dates_bornes"]]
    for date_borne, paires in _par(lambda p: p[0], par_borne):
        bornes = [s for _, s in paires]
        if len(bornes) >= SEUIL_GROUPE:
            m = bornes[0]["mesures"]
            lignes.append(
                f"  • borne {escape(date_borne)} : {len(bornes)} contrats — flux du mois pas encore reçu "
                f"(dernier R64 parc {escape(m['dernier_releve_r64_parc'] or '—')}, "
                f"dernier R151 parc {escape(m['dernier_releve_r151_parc'] or '—')})"
            )
        else:
            lignes.append(f"  • borne {escape(date_borne)} : " + ", ".join(_contrat(s) for s in bornes))
    return lignes


def _sequences_manquantes(groupe: list[dict]) -> list[str]:
    lignes = []
    for s in groupe:
        trous = s["mesures"]["trous"]
        plages = [f"<code>{escape(t['cle_sequence'])}</code> {escape(t['sequences'])}" for t in trous[:TROUS_AFFICHES]]
        if len(trous) > TROUS_AFFICHES:
            plages.append(f"+ {len(trous) - TROUS_AFFICHES} autres")
        lignes.append(f"  • {escape(s['sujet']['flux'])} : " + ", ".join(plages))
    return lignes


def _classes_sans_cadran(groupe: list[dict]) -> list[str]:
    return [
        f"  • {escape(s['sujet']['flux'])} : "
        + ", ".join(
            f"<code>{escape(c['id_calendrier'])}</code> {escape(c['classe_temporelle'])} "
            f"({c['n_valeurs']} valeurs, {c['n_pdl']} PDL)"
            for c in s["mesures"]["classes"]
        )
        for s in groupe
    ]


def formater_sante(corps: dict) -> str:
    """Texte HTML du résumé des signalements : un bloc par code, avec son compte."""
    lignes = [f"<b>Santé</b> — mois {escape(corps['mois'][:7])}"]
    if not corps["signalements"]:
        return lignes[0] + "\n✅ Rien à signaler."
    for code, groupe in _par(lambda s: s["code"], corps["signalements"]):
        groupe = list(groupe)
        lignes.append(f"\n<b>{escape(code)}</b> : {len(groupe)}")
        if code == "borne_manquante":
            lignes += _bornes_manquantes(groupe)
        elif code == "sequence_manquante":
            lignes += _sequences_manquantes(groupe)
        elif code == "classe_sans_cadran":
            lignes += _classes_sans_cadran(groupe)
        elif len(groupe) < SEUIL_GROUPE:
            lignes += [f"  • <code>{escape(_designation(s['sujet']))}</code>" for s in groupe]
    return "\n".join(lignes)


@require_allowed
async def cmd_sante(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = await update.effective_message.reply_html("⏳ Santé — calcul des signalements du mois…")
    try:
        texte = formater_sante(await ElectriCoreClient().get_sante())
    except Exception as e:
        texte = f"❌ Erreur : <code>{escape(e)}</code>"
    await context.bot.edit_message_text(texte, chat_id=msg.chat_id, message_id=msg.message_id, parse_mode="HTML")
