"""Chargeurs de données pour ElectriCore (DuckDB).

Module ERP-agnostique conformément à [ADR-0016](../../../docs/adr/0016-core-erp-agnostique.md) :
toute intégration ERP (Odoo, …) vit dans `electricore.integrations.<erp>`.
"""

from .duckdb import (
    DuckDBConfig,
    DuckDBQuery,
    # API fluide
    affaires,
    audit_sequences,
    c12,
    c15,
    chronologie_releves,
    dernieres_dates_releves,
    derniers_releves_contrats,
    f12_detail,
    f15_detail,
    mesures_sans_cadran,
    r15,
    r15_acc,
    r17,
    r64,
    r67,
    r151,
    releves,
    spine_contrat,
)

__all__ = [
    # API fluide DuckDB (recommandée)
    "c12",
    "c15",
    "r17",
    "r151",
    "r15",
    "r15_acc",
    "f15_detail",
    "f12_detail",
    "r64",
    "r67",
    "releves",
    "spine_contrat",
    "chronologie_releves",
    "dernieres_dates_releves",
    "derniers_releves_contrats",
    "audit_sequences",
    "mesures_sans_cadran",
    "affaires",
    "DuckDBQuery",
    "DuckDBConfig",
]
