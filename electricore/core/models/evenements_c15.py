"""Codes C15 d'entrée et de sortie : propriétaire unique (cf. CONTEXT.md, #838).

Importable par pipelines, builds et loaders (ADR-0019) ; le registre des loaders les
réexporte. Côté dbt, les mêmes listes sont **injectées** via les vars `entrees_c15` /
`sorties_c15` (dbt_project.yml), vérifiées par `tests/ingestion/test_codes_c15_source_unique.py`.
"""

# Le PDL devient actif chez nous.
ENTREES_C15: tuple[str, ...] = ("PMES", "MES", "CFNE")

# Le PDL nous quitte.
SORTIES_C15: tuple[str, ...] = ("RES", "CFNS")

# Un *événement structurant* ouvre ou ferme la présence d'un PDL chez nous (contrairement à une MCT).
EVENEMENTS_STRUCTURANTS: tuple[str, ...] = ENTREES_C15 + SORTIES_C15
