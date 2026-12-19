"""Rendu des messages Telegram en HTML (ADR-0022).

Tout le bot rend en `parse_mode=HTML` : seuls `<`, `>` et `&` sont à échapper,
via `escape()` — fin du mélange Markdown V1/V2 et de ses pièges d'échappement.
"""

import html


def escape(text: object) -> str:
    """Neutralise `<`, `>` et `&` pour insertion sûre dans un message HTML Telegram."""
    return html.escape(str(text), quote=False)


TELEGRAM_MSG_MAX = 4096  # limite dure de l'API Telegram par message


def lignes_sous_limite(lignes: list[str], marge: int = 100) -> list[str]:
    """Le plus long début de `lignes` qui, joint par `\\n`, tient sous la limite Telegram moins `marge`.

    Coupe aux frontières de lignes (chaque ligne reste du HTML bien formé) ; la marge laisse
    la place d'une mention de troncature — sans quoi `edit_message_text` échoue et le bot reste muet.
    """
    gardees: list[str] = []
    taille = 0
    for ligne in lignes:
        taille += len(ligne) + 1
        if taille - 1 > TELEGRAM_MSG_MAX - marge:
            break
        gardees.append(ligne)
    return gardees
