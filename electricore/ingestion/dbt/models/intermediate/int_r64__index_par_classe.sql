-- Couche longue R64 (ADR-0061, #815) : une ligne par (relevé × côté × calendrier × classe
-- temporelle), grandeur CONS/EA. TOUTES les classes sont gardées, côté distributeur ET
-- fournisseur, avec leur cadran éventuel (seed `correspondance_classe_cadran` ; NULL si la
-- classe n'y est pas, ex. P en attendant le cadran pointe, HPSEM côté fournisseur).
--
-- Règles propres au flux, appliquées ici une fois :
-- - métadonnées (étape, contexte, type, unité) du PREMIER couple CONS/EA de la mesure ;
-- - unité de ce premier couple (Wh → kWh entier, floor, ADR-0034) ;
-- - points d'iv = 0 ou sans iv (C1-C4, #760) ; classe identifiée (registres IDX_EAS_* sans
--   classe hors champ, PRD #812) ;
-- - côté distributeur = calendrier DI00000x ou libellé « distributeur » (C1-C4 : `D`) ;
-- - identité de relevé (ADR-0028) : source|pdl|date|type_releve ;
-- - DÉDOUBLONNAGE AVANT LE PIVOT : les fenêtres M023 se chevauchent, le même relevé
--   revient dans plusieurs fichiers. La livraison la plus récente gagne ENTIÈRE, quelles
--   que soient ses classes : une re-livraison qui n'a que des classes sans cadran (spike
--   §2) vide le relevé large `flux_r64` ; ses valeurs restent ici (et le warn les compte).
--
-- `flux_r64` en est le pivot large (côté distributeur, sur les cadrans) ; le mart
-- `mesures_par_classe` la réunit aux autres flux. Accès JSON tolérant + extraction en
-- colonnes nommées AVANT tout filtre (anti-pushdown DuckDB, cf. flux_c15).

with contextes as (
    select
        mesure_id,
        mesure ->> '$.idPrm' as pdl,
        generate_subscripts(ctxs, 1) as ctx_i,
        unnest(ctxs)                 as ctx
    from (
        select mesure_id, mesure, cast(mesure -> '$.contexte' as json[]) as ctxs
        from {{ ref('stg_r64') }}
    )
),

grandeurs as (
    select
        mesure_id,
        pdl,
        ctx_i,
        ctx,
        generate_subscripts(gs, 1) as g_i,
        unnest(gs)                 as g
    from (
        select mesure_id, pdl, ctx_i, ctx, cast(ctx -> '$.grandeur' as json[]) as gs
        from contextes
    )
),

grandeurs_extraites as (
    select
        mesure_id,
        pdl,
        ctx_i,
        g_i,
        ctx ->> '$.etapeMetier'      as etape_metier,
        ctx ->> '$.contexteReleve'   as contexte_releve,
        ctx ->> '$.typeReleve'       as type_releve,
        g ->> '$.grandeurMetier'     as grandeur_metier,
        g ->> '$.grandeurPhysique'   as grandeur_physique,
        g ->> '$.unite'              as unite,
        g
    from grandeurs
),

-- Métadonnées : premier couple contexte/grandeur CONS+EA de chaque mesure.
meta as (
    select *
    from (
        select
            mesure_id, pdl, etape_metier, contexte_releve, type_releve,
            grandeur_metier, grandeur_physique, unite,
            row_number() over (partition by mesure_id order by ctx_i, g_i) as rang
        from grandeurs_extraites
        where grandeur_metier = 'CONS' and grandeur_physique = 'EA'
    )
    where rang = 1
),

calendriers as (
    select
        mesure_id,
        grandeur_metier,
        grandeur_physique,
        unnest(cals) as cal
    from (
        select mesure_id, grandeur_metier, grandeur_physique, cast(g -> '$.calendrier' as json[]) as cals
        from grandeurs_extraites
    )
),

classes as (
    select
        mesure_id,
        grandeur_metier,
        grandeur_physique,
        cal ->> '$.idCalendrier'                  as id_calendrier,
        lower(cal ->> '$.libelleCalendrier')      as libelle_calendrier,
        unnest(cast(cal -> '$.classeTemporelle' as json[])) as classe
    from calendriers
),

points as (
    select
        mesure_id,
        grandeur_metier,
        grandeur_physique,
        id_calendrier,
        libelle_calendrier,
        id_classe,
        p ->> '$.d'              as date_point,
        p ->> '$.v'              as valeur_point,
        p ->> '$.iv'             as iv
    from (
        select
            mesure_id, grandeur_metier, grandeur_physique, id_calendrier, libelle_calendrier,
            classe ->> '$.idClasseTemporelle' as id_classe,
            cast(classe -> '$.valeur' as json[]) as pts
        from classes
    ), unnest(pts) as t(p)
),

-- Filtres sur colonnes nommées (anti-pushdown). iv (indice de vraisemblance) n'est
-- valorisé que pour l'énergie active Linky (guide R6X GUI.0503) : null/absent sur les
-- C1-C4 → point gardé (#760). iv ≠ 0 = index Linky douteux, écarté.
points_valides as (
    select
        mesure_id,
        case when id_calendrier in ('DI000001', 'DI000002', 'DI000003')
                  or libelle_calendrier like '%distributeur%'
             then 'distributeur' else 'fournisseur' end as cote,
        id_calendrier,
        id_classe                              as classe_temporelle,
        cast(date_point as timestamp)          as date_releve,
        cast(valeur_point as bigint)           as valeur
    from points
    where grandeur_metier = 'CONS'
      and grandeur_physique = 'EA'
      and id_classe is not null
      and coalesce(iv, '0') = '0'
      and date_point is not null
      and valeur_point is not null
),

en_tete as (
    select distinct mesure_id, modification_date
    from {{ ref('stg_r64') }}
),

releves as (
    select
        {{ mint_releve_id("'flux_R64'", "meta.pdl", "points_valides.date_releve", "meta.type_releve") }} as releve_id,
        mesure_id as occurrence_id,
        meta.pdl,
        meta.etape_metier,
        meta.contexte_releve,
        meta.type_releve,
        -- Instant (TIMESTAMPTZ) : ancrage heure-mur Paris, convention « début de journée »
        -- native de R64 (ADR-0042). releve_id est minté sur la date naïve ci-dessus.
        timezone('Europe/Paris', points_valides.date_releve) as date_releve,
        cote,
        id_calendrier,
        classe_temporelle,
        case when meta.unite = 'Wh' then 'kWh' else meta.unite end as unite,
        -- // = division entière DuckDB : index cumulés non négatifs → floor exact.
        case when meta.unite = 'Wh' then valeur // 1000 else valeur end as valeur
    from points_valides
    join meta using (mesure_id)
    join en_tete using (mesure_id)
    -- Livraison la plus récente par relevé (même contrat que le merge legacy, primary_key
    -- pdl/type_releve/date_releve = releve_id), ENTIÈRE : dédoublonner PUIS pivoter.
    qualify dense_rank() over (
        partition by releve_id
        order by en_tete.modification_date desc, mesure_id desc
    ) = 1
)

select
    releve_id,
    occurrence_id,
    pdl,
    -- Contexte du relevé (premier couple CONS/EA), repris tel quel par `flux_r64`.
    etape_metier,
    contexte_releve,
    type_releve,
    date_releve,
    cote,
    id_calendrier,
    releves.classe_temporelle,
    correspondance.cadran,
    'index' as grandeur,
    unite,
    -- Une même classe répétée dans une mesure (plusieurs couples CONS/EA, constaté par le
    -- spike) : max(), comme le pivot historique — garde la clé du mart unique.
    max(valeur) as valeur
from releves
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    -- upper : le pivot historique comparait en minuscules (lower(classe) = cadran).
    on correspondance.classe_temporelle = upper(releves.classe_temporelle)
group by all
