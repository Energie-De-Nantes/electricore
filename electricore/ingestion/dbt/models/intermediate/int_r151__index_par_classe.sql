-- Couche longue R151 (ADR-0061, #813) : une ligne par (occurrence de relevé × côté × classe
-- temporelle). TOUTES les classes sont gardées, côté distributeur ET fournisseur, avec leur
-- calendrier et leur cadran éventuel (seed `correspondance_classe_cadran` ; NULL si la
-- classe n'y est pas, ex. INCONNU du calendrier DN999999, HPSEM côté fournisseur).
--
-- Règles propres au flux, appliquées ici une fois : unité d'en-tête du fichier
-- (Wh → kWh entier, floor, ADR-0034) et mint de l'identité de relevé (ADR-0028, date
-- BRUTE). Grain OCCURRENCE (pas de dédoublonnage) : `flux_r151` en est le pivot large
-- (côté distributeur, sur les cadrans) ; le mart `mesures_par_classe` dédoublonne.
with classes as (
    select
        releve_id                                      as occurrence_id,
        pdl,
        cast(releve ->> '$.Date_Releve' as date)       as date_releve_brute,
        'distributeur'                                 as cote,
        releve ->> '$.Id_Calendrier_Distributeur'      as id_calendrier,
        unite,
        c.classe
    from {{ ref('stg_r151') }},
        unnest(cast(releve -> '$.Classe_Temporelle_Distributeur' as json[])) as c(classe)

    union all

    select
        releve_id,
        pdl,
        cast(releve ->> '$.Date_Releve' as date),
        'fournisseur',
        releve ->> '$.Id_Calendrier_Fournisseur',
        unite,
        c.classe
    from {{ ref('stg_r151') }},
        unnest(cast(releve -> '$.Classe_Temporelle' as json[])) as c(classe)
)

select
    {{ mint_releve_id("'flux_R151'", "pdl", "date_releve_brute", "false") }} as releve_id,
    occurrence_id,
    pdl,
    -- Instant minuit Paris J+1 (ADR-0042), comme flux_r151.
    timezone('Europe/Paris', date_releve_brute::timestamp + interval '1 day') as date_releve,
    cote,
    id_calendrier,
    classes.classe ->> '$.Id_Classe_Temporelle'    as classe_temporelle,
    correspondance.cadran,
    'index'                                        as grandeur,
    case when unite = 'Wh' then 'kWh' else unite end as unite,
    -- // = division entière DuckDB : index cumulés non négatifs → floor exact.
    case when unite = 'Wh'
         then cast(classes.classe ->> '$.Valeur' as bigint) // 1000
         else cast(classes.classe ->> '$.Valeur' as bigint)
    end                                            as valeur
from classes
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    -- upper : le pivot historique comparait en minuscules (lower(classe) = cadran).
    on correspondance.classe_temporelle = upper(classes.classe ->> '$.Id_Classe_Temporelle')
