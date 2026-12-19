"""Audit lecture seule : factures brouillon d'une campagne avec plusieurs lignes de même catégorie.

Erreur de manip historique : un changement de produit (passage en tarif solidaire, pro,
changement d'option ou de puissance) ajoute une ligne sans remettre l'ancienne à 0.
Le notebook écrit la même quantité Enedis sur chaque ligne de la catégorie, ce qui
facture deux fois.

Pour chaque facture et chaque catégorie (Abonnement, Base, HP, HC), on compte :
- les lignes de facture à quantité > 0 (au moins 2 ⇒ facturé en double, signalé « DOUBLE ») ;
- les lignes de commande actives, product_uom_qty > 0 (au moins 2 ⇒ ça recommencera le mois prochain).

Usage :
    uv run python scripts/audit_lignes_multiples.py [2026-10-05]
"""

import csv
import sys
from collections import defaultdict

from electricore.config import charger_config_odoo
from electricore.integrations.odoo.reader import OdooReader

ancre = sys.argv[1] if len(sys.argv) > 1 else "2026-10-05"
SORTIE = f"audit-lignes-multiples-{ancre}.csv"


def categorie(nom: str) -> str | None:
    n = nom.lower()
    if n.startswith("abonnement"):
        return "Abonnement"
    if "heures pleines" in n:
        return "HP"
    if "heures creuses" in n:
        return "HC"
    if n.startswith("consommation") and "base" in n:
        return "Base"
    return None


config = charger_config_odoo()
ODOO_URL = config["url"].rstrip("/")

with OdooReader(config=config) as odoo:
    lignes = odoo.execute(
        "account.move.line",
        "search_read",
        args=[
            [
                ("move_id.invoice_date", "=", ancre),
                ("parent_state", "=", "draft"),
                ("display_type", "=", "product"),
            ]
        ],
        kwargs={"fields": ["move_id", "product_id", "quantity", "sale_line_ids"]},
    )
    ids_sol = sorted({s for li in lignes for s in li["sale_line_ids"]})
    sols = {
        s["id"]: s
        for s in odoo.execute(
            "sale.order.line",
            "read",
            args=[ids_sol],
            kwargs={"fields": ["order_id", "product_uom_qty"]},
        )
    }
    ids_so = sorted({s["order_id"][0] for s in sols.values()})
    sos = {
        s["id"]: s
        for s in odoo.execute("sale.order", "read", args=[ids_so], kwargs={"fields": ["name", "x_lisse", "x_pdl"]})
    }

groupes = defaultdict(list)  # (move_id, catégorie) → lignes
for li in lignes:
    cat = categorie(li["product_id"][1]) if li["product_id"] else None
    if cat:
        groupes[(li["move_id"][0], cat)].append(li)

rapport = []
for (move_id, cat), ls in groupes.items():
    if len(ls) < 2:
        continue
    sol = [sols[s] for li in ls for s in li["sale_line_ids"] if s in sols]
    so = sos.get(sol[0]["order_id"][0]) if sol else None
    nb_fact = sum(1 for li in ls if li["quantity"] > 0)
    nb_cmd = sum(1 for s in sol if s["product_uom_qty"] > 0)
    produits = " | ".join(f"{li['product_id'][1]} = {li['quantity']:g}" for li in ls)
    rapport.append(
        {
            "commande": so["name"] if so else "?",
            "lisse": bool(so and so["x_lisse"]),
            "pdl": so["x_pdl"] if so else "",
            "facture_id": move_id,
            "categorie": cat,
            "solidaire": "solidaire" in produits.lower(),
            "lignes_facture_qte_pos": nb_fact,
            "lignes_commande_actives": nb_cmd,
            "verdict": "DOUBLE" if nb_fact >= 2 else ("A NETTOYER" if nb_cmd >= 2 else "ok (une seule active)"),
            "produits": produits,
            "lien_facture": f"{ODOO_URL}/web#id={move_id}&model=account.move&view_type=form",
        }
    )

rapport.sort(key=lambda r: (r["verdict"] != "DOUBLE", r["verdict"] != "A NETTOYER", not r["solidaire"], r["commande"]))
with open(SORTIE, "w", encoding="utf-8-sig", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rapport[0].keys()) if rapport else ["commande"], delimiter=";")
    w.writeheader()
    w.writerows(rapport)

print(f"{len(lignes)} lignes de facture lues · {len(rapport)} (facture, catégorie) avec plusieurs lignes")
for verdict in ("DOUBLE", "A NETTOYER", "ok (une seule active)"):
    sel = [r for r in rapport if r["verdict"] == verdict]
    print(f"\n== {verdict} : {len(sel)} (dont solidaires : {sum(r['solidaire'] for r in sel)})")
    for r in sel:
        lis = " [lissé]" if r["lisse"] else ""
        print(f"  {r['commande']}{lis} {r['categorie']:<10} {r['produits']}")
print(f"\nCSV : {SORTIE}")
