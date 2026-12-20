-- Couche longue R67 (ADR-0061, #818) : une ligne par (occurrence × période [debut, fin) ×
-- grille × calendrier × classe temporelle), grandeur ÉNERGIE (CONS/EA). TOUTES les classes
-- sont gardées, grille distributeur (`D`) ET fournisseur (`F`), avec leur cadran éventuel
-- (seed `correspondance_classe_cadran` : HPE → hpb, HCE → hcb ; NULL si absente).
--
-- Forme C4 (spike #811) : grille `D` SANS code calendrier (`id_calendrier` NULL), classes
-- HPH/HCH/HPE/HCE/Pointe — l'énergie d'été (HPE/HCE) n'est plus jetée au pivot.
--
-- Règles propres au flux, appliquées ici une fois : Wh → kWh par `floor` explicite
-- (ADR-0034/0047 : négatifs préservés, PAS `// 1000` qui tronque vers zéro) et clé de
-- période `periode_id` (ADR-0047). Grain OCCURRENCE (pas de dédoublonnage) : `flux_r67`
-- en est le pivot large (priorité de grille ADR-0047), le mart `mesures_par_classe`
-- dédoublonne la re-livraison.
--
-- Accès JSON tolérant + extraction en colonnes nommées AVANT tout filtre (anti-pushdown
-- DuckDB, cf. flux_r64/flux_c15).
with contextes as (
    select
        mesure_id,
        modification_date,
        mesure ->> '$.idPrm'                  as pdl,
        mesure ->> '$.periode.dateDebut'      as periode_debut,
        mesure ->> '$.periode.dateFin'        as periode_fin,
        unnest(cast(mesure -> '$.contexte' as json[])) as ctx
    from {{ ref('stg_r67') }}
),

grandeurs as (
    select
        mesure_id, modification_date, pdl, periode_debut, periode_fin,
        ctx ->> '$.idMotifReleve'    as id_motif_releve,
        g ->> '$.grandeurMetier'     as grandeur_metier,
        g ->> '$.grandeurPhysique'   as grandeur_physique,
        g ->> '$.unite'              as unite,
        g
    from contextes, unnest(cast(ctx -> '$.grandeur' as json[])) as t(g)
),

classes as (
    select
        mesure_id, modification_date, pdl, periode_debut, periode_fin, id_motif_releve, unite,
        grandeur_metier, grandeur_physique,
        cal ->> '$.codeGrille'               as code_grille,
        cal ->> '$.codeCalendrier'           as id_calendrier,
        cl ->> '$.idClasseTemporelle'        as classe_temporelle,
        cl
    from grandeurs,
        unnest(cast(g -> '$.calendrier' as json[])) as t1(cal),
        unnest(cast(cal -> '$.classeTemporelle' as json[])) as t2(cl)
),

-- Quantités à plat, champs nommés extraits avant le filtre CONS/EA.
quantites as (
    select
        mesure_id, modification_date, pdl, periode_debut, periode_fin, id_motif_releve, unite,
        grandeur_metier, grandeur_physique, code_grille, id_calendrier, classe_temporelle,
        q ->> '$.dbtMesure'          as dbt_mesure,
        q ->> '$.finMesure'          as fin_mesure,
        q ->> '$.codeNature'         as code_nature,
        q ->> '$.codeStatut'         as code_statut,
        q ->> '$.dateCreation'       as date_creation,
        q ->> '$.quantite'           as quantite
    from classes, unnest(cast(cl -> '$.quantite' as json[])) as t(q)
)

select
    {{ mint_releve_id("'flux_R67'", "pdl", "cast(dbt_mesure as date)", "cast(fin_mesure as date)") }} as periode_id,
    mesure_id                                      as occurrence_id,
    modification_date,
    pdl,
    cast(dbt_mesure as date)                       as debut,
    cast(fin_mesure as date)                       as fin,
    cast(periode_debut as timestamp)               as periode_debut,
    cast(periode_fin as timestamp)                 as periode_fin,
    id_motif_releve,
    code_nature,
    code_statut,
    cast(date_creation as timestamp)               as date_creation,
    case when code_grille = 'D' then 'distributeur' else 'fournisseur' end as cote,
    code_grille,
    id_calendrier,
    quantites.classe_temporelle,
    correspondance.cadran,
    'energie'                                      as grandeur,
    case when unite = 'Wh' then 'kWh' else unite end as unite,
    case when unite = 'Wh'
         then cast(floor(cast(quantite as bigint) / 1000.0) as bigint)
         else cast(quantite as bigint)
    end                                            as valeur
from quantites
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    on correspondance.classe_temporelle = upper(quantites.classe_temporelle)
where grandeur_metier = 'CONS'
  and grandeur_physique = 'EA'
  and quantites.classe_temporelle is not null
  and dbt_mesure is not null
  and fin_mesure is not null
