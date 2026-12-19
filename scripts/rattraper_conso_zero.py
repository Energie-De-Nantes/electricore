"""Rattrapage one-off : conso non lissées gravées à 0 par l'injection du 03/10/2026 (edn).

L'injection faite pendant le trou d'ingestion a écrit 0 sur les lignes de conso. Depuis,
`a_facturer` (quantité > 0, ADR-0014) les classe `a_supprimer` et le notebook ne les
réécrit plus. Ce script réécrit UNIQUEMENT ces lignes, sans supprimer de brouillon.

Une ligne est retenue si elle remplit toutes ces conditions :
- facture brouillon (quel que soit le statut de la commande), non lissée, Base/HP/HC ;
- quantité Odoo == 0 et quantite_enedis > 0 ;
- ligne de commande liée ACTIVE (`sale.order.line.product_uom_qty > 0`). C'est ce qui
  écarte les lignes obsolètes après un changement de produit (ex. HP/HC → Base),
  sinon on facturerait deux fois.

Ensuite, relancer le notebook facturation normalement : les lignes réparées sont
redevenues `a_facturer`, il réécrit les en-têtes et les statuts.

Source : l'onglet Réconciliation d'un export bot /facturation (xlsx), puis relecture
d'Odoo au lancement : on ne garde que les lignes ENCORE à 0 dans une facture ENCORE
brouillon, pour ne pas écraser ce qui a bougé depuis l'export.

Usage :
    uv run --with fastexcel python scripts/rattraper_conso_zero.py <export.xlsx>        # simulation
    uv run --with fastexcel python scripts/rattraper_conso_zero.py <export.xlsx> --go   # écrit
"""

import sys

import polars as pl

from electricore.config import charger_config_odoo
from electricore.integrations.odoo.reader import OdooReader
from electricore.integrations.odoo.writers import OdooWriter

export = sys.argv[1]
go = "--go" in sys.argv
config = charger_config_odoo()

reco = pl.read_excel(export, sheet_name="Réconciliation", infer_schema_length=0).with_columns(
    pl.col("quantite", "quantite_enedis").cast(pl.Float64),
    pl.col("invoice_line_ids").cast(pl.Float64).cast(pl.Int64),
    (pl.col("est_brouillon") == "true").alias("est_brouillon"),
    (pl.col("x_lisse") == "true").alias("x_lisse"),
)

# Facture brouillon, et non `est_brouillon` : celui-ci exige aussi une commande en draft,
# or des relances du notebook ont passé en checked des commandes dont la conso est à 0.
candidates = reco.filter(
    (pl.col("state_account_move") == "draft")
    & ~pl.col("x_lisse").fill_null(False)
    & pl.col("categorie_produit").is_in(["Base", "HP", "HC"])
    & (pl.col("quantite") == 0)
    & (pl.col("quantite_enedis") > 0)
)
ids_lignes = candidates["invoice_line_ids"].to_list()

with OdooReader(config=config) as odoo:
    # Relecture Odoo : seules les lignes encore à 0 dans un brouillon restent candidates.
    liens = odoo.search_read(
        "account.move.line",
        [("id", "in", ids_lignes), ("quantity", "=", 0), ("parent_state", "=", "draft")],
        ["sale_line_ids"],
    )
    # search_read renomme `id` en `<modèle>_id`.
    liens = liens.explode("sale_line_ids").rename({"account_move_line_id": "invoice_line_ids"})
    commandes = odoo.search_read(
        "sale.order.line", [("id", "in", liens["sale_line_ids"].drop_nulls().to_list())], ["product_uom_qty"]
    ).rename({"sale_order_line_id": "sale_line_ids"})

actives = (
    liens.join(commandes, on="sale_line_ids", how="left")
    .group_by("invoice_line_ids")
    .agg(pl.col("product_uom_qty").max())
    .filter(pl.col("product_uom_qty") > 0)["invoice_line_ids"]
)
a_ecrire = candidates.filter(pl.col("invoice_line_ids").is_in(actives.implode()))
perimees = candidates.height - liens["invoice_line_ids"].n_unique()

print(f"Export : {export}")
print(f"Candidates dans l'export (brouillon, non lissé, conso à 0, Enedis > 0) : {candidates.height}")
print(f"Écartées, plus à 0 ou plus en brouillon dans Odoo : {perimees}")
print(f"Écartées, ligne de commande obsolète (qty 0) : {candidates.height - perimees - a_ecrire.height}")
print(f"À réécrire : {a_ecrire.height}")
print(a_ecrire.group_by("categorie_produit").len())

records = a_ecrire.select(pl.col("invoice_line_ids").alias("id"), pl.col("quantite_enedis").alias("quantity"))
with OdooWriter(config=config, sim=not go) as writer:
    rapport = writer.update("account.move.line", records.to_dicts())

mode = "ÉCRIT" if go else "SIMULATION (relancer avec --go pour écrire)"
print(f"{mode} : {len(rapport.ids_reussis)} ok, {len(rapport.echecs)} échec(s)")
for echec in rapport.echecs:
    print(f"  ✗ account.move.line #{echec.id} : {echec.raison}")
