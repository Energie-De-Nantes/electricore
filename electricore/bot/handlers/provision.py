"""Domaine `/provision` : estimation de provision des lissés (#487, ADR-0048).

`/provision <pdl>` dérive en cœur-pur, depuis flux_r67 (cold-start), la *provision d'énergie*
d'un lissé en **kWh** (annuel par cadran + provision mensuelle `/12` plate) + couverture /
profondeur / qualité, et un **signal alertable** (couverture insuffisante ou qualité estimée
— la lib expose le signal, l'aval alerte, ADR-0037). **Aucun €** (prix fournisseur = ERP,
ADR-0016/0027). ERP-agnostique : pas de `@require_odoo` (chemin DuckDB pur).
"""

from electricore_client.models import RapportProvision
from telegram import Update
from telegram.ext import ContextTypes

from electricore.bot.auth import require_allowed
from electricore.bot.client import ElectriCoreClient
from electricore.bot.format import escape

_USAGE = "Usage : /provision <PDL>  (ex: /provision 12345678901234)"

# Cadrans à afficher dans l'ordre métier (base + hp/hc ; les 4 sous-cadrans restent dans
# l'API mais on garde le texte du bot lisible).
_CADRANS_AFFICHES = (("base", "Base"), ("hp", "HP"), ("hc", "HC"))


def formater_estimation(rapport: RapportProvision) -> str:
    """Texte HTML de l'estimation de provision (provision base/HP/HC + couverture + signal)."""
    pdl = rapport.pdl
    est = rapport.estimation
    if not rapport.trouve or est is None:
        return (
            f"<b>Provision</b> — <code>{escape(pdl)}</code>\n"
            "Aucune mesure R67 dans la fenêtre de 12 mois : estimation impossible (repli manuel)."
        )

    lignes = [f"<b>Provision estimée</b> — <code>{escape(pdl)}</code>"]

    # Provision mensuelle (kWh) par cadran présent (profondeur cohérente déclarée).
    lignes.append("Provision mensuelle (/12 plate) :")
    for cle, libelle in _CADRANS_AFFICHES:
        mensuel = getattr(est, f"energie_{cle}_mensuel_kwh")
        annuel = getattr(est, f"energie_{cle}_kwh")
        if mensuel is not None:
            lignes.append(f"  • {libelle} : <b>{mensuel:.0f} kWh/mois</b> ({annuel:.0f} kWh/an)")

    lignes.append(f"Profondeur cadran : {escape(est.profondeur_cadran)}")

    # Couverture.
    drapeau = "✅" if est.couverture_suffisante else "⚠️"
    debut, fin = est.couverture_debut, est.couverture_fin
    plage = f" ({debut.isoformat()} → {fin.isoformat()})" if debut is not None and fin is not None else ""
    lignes.append(f"Couverture : {drapeau} {est.couverture_mois:.1f} mois{plage}")

    # Qualité + signal alertable.
    regul = " · régularisation présente" if est.presence_regularisation else ""
    lignes.append(f"Qualité : {escape(est.qualite)}{escape(regul)}")
    if est.signal_alertable:
        lignes.append("🔔 Signal : estimation à vérifier (couverture insuffisante ou qualité estimée).")

    return "\n".join(lignes)


@require_allowed
async def cmd_provision(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await update.effective_message.reply_text(_USAGE)
        return

    pdl = context.args[0]
    msg = await update.effective_message.reply_html(f"⏳ Estimation de provision — <code>{escape(pdl)}</code>…")
    try:
        rapport = await ElectriCoreClient().get_provision_estimation(pdl)
    except Exception as e:
        await context.bot.edit_message_text(
            f"❌ Erreur : <code>{escape(e)}</code>",
            chat_id=msg.chat_id,
            message_id=msg.message_id,
            parse_mode="HTML",
        )
        return
    await context.bot.edit_message_text(
        formater_estimation(rapport), chat_id=msg.chat_id, message_id=msg.message_id, parse_mode="HTML"
    )
