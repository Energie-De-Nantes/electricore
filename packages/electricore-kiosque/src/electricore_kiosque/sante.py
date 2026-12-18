import marimo

__generated_with = "0.23.9"
app = marimo.App(width="medium")

with app.setup:
    from datetime import date, timedelta

    import marimo as mo

    from electricore_kiosque import config, helpers

    # Présentation pure (#791, ADR-0060) : les signalements viennent de `GET /sante`,
    # ce notebook ne calcule rien — il les liste, tels quels, sans gravité.
    ERREURS_AFFICHABLES = (helpers.CleApiRefusee, helpers.ServiceIndisponible, config.ApiUrlManquante)


@app.cell(hide_code=True)
def _():
    mo.md(
        "## Santé\n\n"
        "Colle ta clé API : la liste des **signalements** du mois, des faits constatés "
        "sur les données (un code, ce sur quoi il porte, les chiffres mesurés). "
        "Aucun n'est plus grave qu'un autre : à toi de juger."
    )
    return


@app.cell
def _():
    cle = mo.ui.text(label="Clé API", kind="password")
    mo.output.replace(cle)
    return (cle,)


@app.cell
def _():
    # Les 24 derniers mois, plus « dernier disponible » (défaut : l'API choisit).
    _mois = [date.today().replace(day=1)]
    for _ in range(23):
        _mois.append((_mois[-1] - timedelta(days=1)).replace(day=1))
    choix_mois = mo.ui.dropdown(
        {"Dernier mois disponible": None} | {m.strftime("%Y-%m"): m.isoformat() for m in _mois},
        value="Dernier mois disponible",
        label="Mois",
    )
    mo.output.replace(choix_mois)
    return (choix_mois,)


@app.cell
def _(choix_mois, cle):
    if not cle.value:
        mo.stop(True, mo.md("_En attente d'une clé API…_"))
    try:
        mois_servi, lignes = helpers.recuperer_sante(cle.value, mois=choix_mois.value)
    except ERREURS_AFFICHABLES as exc:
        mo.stop(True, mo.md(f"⚠️ **{exc}**"))
    if not lignes:
        mo.stop(True, mo.md(f"✅ Rien à signaler pour le mois du {mois_servi}."))
    return lignes, mois_servi


@app.cell
def _(lignes):
    # Un widget par cellule, lié à un nom global (#721) : overridable seul via `app.run(defs=…)`.
    # Aucune sélection = pas de filtre.
    # Rendus dans leur propre cellule : la dernière sortie reste la seule liste.
    filtre_sujet = mo.ui.dropdown(sorted({ligne["sujet"] for ligne in lignes}), label="Sujet", allow_select_none=True)
    mo.output.replace(filtre_sujet)
    return (filtre_sujet,)


@app.cell
def _(lignes):
    filtre_code = mo.ui.dropdown(sorted({ligne["code"] for ligne in lignes}), label="Code", allow_select_none=True)
    mo.output.replace(filtre_code)
    return (filtre_code,)


@app.cell
def _(filtre_code, filtre_sujet, lignes, mois_servi):
    affichees = [
        ligne
        for ligne in lignes
        if filtre_sujet.value in (None, ligne["sujet"]) and filtre_code.value in (None, ligne["code"])
    ]
    mo.vstack(
        [
            mo.md(f"**{len(affichees)} signalement(s) pour le mois du {mois_servi}**"),
            mo.ui.table(affichees),
        ]
    )
    return


if __name__ == "__main__":
    app.run()
