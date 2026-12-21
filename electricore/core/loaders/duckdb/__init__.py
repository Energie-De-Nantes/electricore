"""
Chargeur DuckDB pour pipelines ElectriCore - Architecture fonctionnelle.

Ce module fournit une API fluide et fonctionnelle pour charger les données
depuis DuckDB vers Polars avec validation Pandera.

Architecture :
- config.py : Configuration et connexions (immutable)
- query.py : Query builder immutable avec lazy evaluation
- sql.py : Génération SQL fonctionnelle (build_base_query = SELECT *)
- descriptor.py : FluxDescriptor — descripteur unifié d'un flux/mart (#389)
- registry.py : Registre unique des descripteurs de flux
- helpers.py : Fonctions factory

API publique :
- c15(), c12(), r17(), r151(), r15(), r15_acc(), f15_detail(), f12_detail(), r64(), r67(),
  affaires() : Query builders par extraction (ADR-0053)
- releves() : modèle de relevés canonique dbt (C15 + R64 + R151, ADR-0029)
- DuckDBQuery : Builder immutable avec méthodes chainables
"""

# Imports internes
# Codes C15 réexportés : leur propriétaire est `core/models/evenements_c15.py` (#838).
from electricore.core.models.evenements_c15 import ENTREES_C15, SORTIES_C15

from .config import DuckDBConfig, DuckDBLockError, duckdb_readonly_conn
from .helpers import (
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
    flux,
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
from .query import DuckDBQuery
from .registry import FluxInconnu

# =============================================================================
# EXPORTS PUBLICS
# =============================================================================

__all__ = [
    # Configuration
    "DuckDBConfig",
    "DuckDBLockError",
    "duckdb_readonly_conn",
    # Query builder
    "DuckDBQuery",
    # API fluide (recommandée)
    "flux",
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
    "FluxInconnu",
    # Groupings C15 canoniques (cf. CONTEXT.md)
    "ENTREES_C15",
    "SORTIES_C15",
]
