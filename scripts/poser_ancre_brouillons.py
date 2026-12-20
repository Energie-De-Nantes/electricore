"""Pose la date-ancre courante sur les brouillons énergie sans date (#564, ADR-0055).

Cible les mêmes factures que le check pré-campagne : brouillons (`account.move`
draft) des commandes énergie (`x_pdl` renseigné). Seuls les brouillons SANS date
sont datés ; un brouillon daté ailleurs qu'à l'ancre est signalé, jamais modifié.

Usage :
    uv run python scripts/poser_ancre_brouillons.py        # simulation (aucune écriture)
    uv run python scripts/poser_ancre_brouillons.py --go   # écrit dans Odoo
"""

import sys
from datetime import date

import polars as pl

from electricore.config import charger_config_odoo
from electricore.integrations.odoo.helpers import query
from electricore.integrations.odoo.reader import OdooReader
from electricore.integrations.odoo.verification import ancre_courante
from electricore.integrations.odoo.writers import OdooWriter

go = "--go" in sys.argv
ancre = ancre_courante(date.today())
config = charger_config_odoo()

with OdooReader(config=config) as odoo:
    brouillons = (
        query(odoo, "sale.order", domain=[("x_pdl", "!=", False)], fields=["name", "invoice_ids"])
        .follow("invoice_ids", domain=[("state", "=", "draft")], fields=["name", "invoice_date"])
        .collect()
    )

sans_date = brouillons.filter(pl.col("invoice_date").is_null())
hors_ancre = brouillons.filter(pl.col("invoice_date").is_not_null() & (pl.col("invoice_date") != ancre))
# Après follow(), l'id du account.move vit dans la colonne de relation explosée
# `invoice_ids` (même convention que verification._brouillons_hors_ancre).
ids = sans_date["invoice_ids"].unique().to_list()

print(f"Ancre courante : {ancre}")
print(f"Brouillons énergie sans date : {len(ids)}")
if hors_ancre.height:
    print(f"⚠️  {hors_ancre.height} brouillon(s) daté(s) HORS ancre — non touchés, à examiner :")
    print(hors_ancre.select("name", "name_account_move", "invoice_date"))

with OdooWriter(config=config, sim=not go) as writer:
    rapport = writer.update("account.move", [{"id": i, "invoice_date": ancre} for i in ids])

mode = "ÉCRIT" if go else "SIMULATION (relancer avec --go pour écrire)"
print(f"{mode} : {len(rapport.ids_reussis)} ok, {len(rapport.echecs)} échec(s)")
for echec in rapport.echecs:
    print(f"  ✗ account.move #{echec.id} : {echec.raison}")
