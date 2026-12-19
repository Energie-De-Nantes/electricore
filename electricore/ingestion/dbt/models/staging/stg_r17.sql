-- Éclatement R17 au grain du RELEVÉ : une ligne par Donnees_Releve d'un Corps_PRM.
--
-- R17 (SGE GUI 0131, XSD 0132 v1.9.1) : index et consommations des PRM C2-C4, dont
-- l'autoconsommation collective (Type_PRM). Même politique que stg_r15 : accès JSON
-- tolérant, `xml_vers_dict` → « conteneur = liste » (Corps_PRM, Donnees_Releve toujours
-- tableaux). releve_id = fichier + position PRM + position relevé (clé d'occurrence).
-- Volumes faibles (segments C2-C4) : pas de scan_par_partitions (piège n° 4).

with prms as (
    select
        file_name,
        modification_date,
        file_name || '#' || generate_subscripts(prms, 1) as prm_id,
        unnest(prms)                                      as prm
    from (
        select file_name, modification_date, cast(content -> '$.Corps_PRM' as json[]) as prms
        from {{ source('flux_raw', 'raw_r17') }}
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
