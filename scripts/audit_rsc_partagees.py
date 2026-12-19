"""Audit lecture seule : RSC partagées par plusieurs commandes Odoo.

Une RSC Enedis est propre à un couple (client, PDL). Si deux commandes ACTIVES de
clients DIFFÉRENTS portent la même RSC, l'une des deux a reçu la RSC de l'autre.
Cas typique : un déménagement, puis `notebooks/injection_rsc.py` (règle #580) qui
attribue l'unique RSC en service du PDL à toutes ses commandes, y compris celle de
l'ancien occupant restée active. L'ancien occupant est alors facturé sur la
consommation du nouveau, et sa propre fin de contrat n'est jamais facturée.

Usage :
    uv run python scripts/audit_rsc_partagees.py
"""

import csv
from collections import defaultdict

from electricore.config import charger_config_odoo
from electricore.integrations.odoo.reader import OdooReader

SORTIE = "audit-rsc-partagees.csv"
ACTIF = "3_progress"

config = charger_config_odoo()
ODOO_URL = config["url"].rstrip("/")

with OdooReader(config=config) as odoo:
    commandes = odoo.execute(
        "sale.order",
        "search_read",
        args=[[("x_pdl", "!=", False), ("state", "=", "sale"), ("x_ref_situation_contractuelle", "!=", False)]],
        kwargs={
            "fields": [
                "name",
                "x_pdl",
                "x_ref_situation_contractuelle",
                "partner_id",
                "subscription_state",
                "start_date",
                "end_date",
                "x_lisse",
            ]
        },
    )

par_rsc = defaultdict(list)
for c in commandes:
    par_rsc[c["x_ref_situation_contractuelle"]].append(c)

lignes = []
for rsc, cs in par_rsc.items():
    if len(cs) < 2:
        continue
    actives = [c for c in cs if c["subscription_state"] == ACTIF]
    clients_actifs = {c["partner_id"][0] for c in actives if c["partner_id"]}
    if len(actives) >= 2 and len(clients_actifs) >= 2:
        verdict = "DANGER : clients différents, tous actifs"
    elif len(actives) >= 2:
        verdict = "doublon actif, même client"
    else:
        verdict = "ok (un seul actif)"
    for c in sorted(cs, key=lambda c: c["start_date"] or ""):
        lignes.append(
            {
                "verdict": verdict,
                "rsc": rsc,
                "pdl": c["x_pdl"],
                "commande": c["name"],
                "client": c["partner_id"][1] if c["partner_id"] else "",
                "etat_abonnement": c["subscription_state"],
                "debut": c["start_date"] or "",
                "fin": c["end_date"] or "",
                "lisse": bool(c["x_lisse"]),
                "lien": f"{ODOO_URL}/web#id={c['id']}&model=sale.order&view_type=form",
            }
        )

ordre = {"DANGER : clients différents, tous actifs": 0, "doublon actif, même client": 1, "ok (un seul actif)": 2}
lignes.sort(key=lambda r: (ordre[r["verdict"]], r["rsc"], r["debut"]))
with open(SORTIE, "w", encoding="utf-8-sig", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(lignes[0].keys()) if lignes else ["verdict"], delimiter=";")
    w.writeheader()
    w.writerows(lignes)

print(f"{len(commandes)} commandes avec RSC · {sum(1 for cs in par_rsc.values() if len(cs) > 1)} RSC partagées")
for verdict in ordre:
    sel = [r for r in lignes if r["verdict"] == verdict]
    print(f"\n== {verdict} : {len({r['rsc'] for r in sel})} RSC")
    if verdict != "ok (un seul actif)":
        for r in sel:
            print(
                f"  {r['rsc']} {r['pdl']} {r['commande']:<7} {r['etat_abonnement']:<11} {r['debut']} → {r['fin'] or '…'}  {r['client']}"
            )
print(f"\nCSV : {SORTIE}")
