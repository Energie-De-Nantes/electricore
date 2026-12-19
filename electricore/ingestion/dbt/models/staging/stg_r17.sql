-- Éclatement R17 au grain du RELEVÉ : une ligne par Donnees_Releve d'un Corps_PRM.
--
-- R17 (SGE GUI 0131, XSD 0132 v1.9.1) : index et consommations des PRM C2-C4, dont
-- l'autoconsommation collective (Type_PRM). Même politique que stg_r15 : accès JSON
-- tolérant, `xml_vers_dict` → « conteneur = liste » (Corps_PRM, Donnees_Releve toujours
-- tableaux). releve_id = fichier + position PRM + position relevé (clé d'occurrence).
-- Volumes faibles (segments C2-C4) : pas de scan_par_partitions (piège n° 4).
--
-- Table brute OPTIONNELLE (#647) : un fournisseur sans PRM C2-C4 n'en reçoit jamais. Le
-- mart `mesures_par_classe` lit le R17 (#820) et tire donc ce modèle même sans R17 : la
-- vue lit alors une relation vide de même forme (même motif qu'`audit_sequences`).
-- `source()` est appelé hors condition pour garder la lignée dbt.
{%- set src_r17 = source('flux_raw', 'raw_r17') %}
{%- set r17_present = execute and adapter.get_relation(
        database=src_r17.database, schema=src_r17.schema, identifier=src_r17.identifier) is not none %}

with prms as (
    select
        file_name,
        modification_date,
        file_name || '#' || generate_subscripts(prms, 1) as prm_id,
        unnest(prms)                                      as prm
    from (
        select file_name, modification_date, cast(content -> '$.Corps_PRM' as json[]) as prms
        {%- if r17_present %}
        from {{ src_r17 }}
        {%- else %}
        from (select null::varchar as file_name, null::timestamptz as modification_date, null::json as content where false)
        {%- endif %}
    )
)

select
    file_name,
    modification_date,
    pdl,
    id_historique,
    type_prm,
    num_sous_lot,
    date_sous_lot,
    segment,
    prm_id || '#' || generate_subscripts(releves, 1) as releve_id,
    unnest(releves)                                   as releve
from (
    select
        file_name,
        modification_date,
        prm_id,
        prm ->> '$.Id_PRM'                        as pdl,
        prm ->> '$.Id_Historique'                 as id_historique,
        prm ->> '$.Type_PRM'                      as type_prm,
        prm ->> '$.Num_Sous_Lot'                  as num_sous_lot,
        prm ->> '$.Date_Sous_Lot'                 as date_sous_lot,
        prm ->> '$.Segment'                       as segment,
        cast(prm -> '$.Donnees_Releve' as json[]) as releves
    from prms
)
