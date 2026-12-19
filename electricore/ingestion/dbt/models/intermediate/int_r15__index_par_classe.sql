-- Couche longue R15 (ADR-0061, #816) : une ligne par (occurrence de relevé × côté × classe
-- temporelle). TOUTES les classes d'index sont gardées, côté distributeur
-- (Classe_Temporelle_Distributeur, Id_Calendrier_Distributeur) ET fournisseur
-- (Classe_Temporelle, Id_Calendrier), avec leur cadran éventuel (seed
-- `correspondance_classe_cadran` ; NULL si la classe n'y est pas, ex. THN du calendrier
-- DN999999).
--
-- Règles propres au flux, appliquées ici une fois (GUI.0292 v3.0.4, #753) :
-- - index seulement : Classe_Mesure = 1 (index cumulé), Sens_Mesure = 0 (soutirage) ;
--   les consommations (Classe_Mesure 2, 3, 4) n'entrent pas ;
-- - rectification : un relevé réémis en Statut_Releve = ANNULE porte l'Id_Releve du relevé
--   qu'il annule ; les deux sont écartés (le RECTIFICATIF, nouvel Id_Releve, reste) ;
-- - identité de relevé (ADR-0028) mintée comme flux_r15.
-- Le choix de la grille (distributeur d'abord, fournisseur en repli au niveau d'ouverture
-- 0) reste au pivot large `flux_r15` : ici les deux côtés sont gardés.
with flat as (
    select
        releve_id                                      as occurrence_id,
        pdl,
        cast(releve ->> '$.Date_Releve' as timestamptz) as date_releve,
        releve ->> '$.Id_Releve'                       as id_releve,
        releve ->> '$.Statut_Releve'                   as statut_releve,
        releve
    from {{ ref('stg_r15') }}
),

-- Écarte tout Id_Releve annulé ; l'auto-correspondance écarte aussi la ligne ANNULE elle-même.
retenus as (
    select * from flat
    where not exists (
        select 1 from flat as annule
        where annule.statut_releve = 'ANNULE' and annule.id_releve = flat.id_releve
    )
),

classes as (
    select
        occurrence_id, pdl, date_releve,
        'distributeur'                                 as cote,
        releve ->> '$.Id_Calendrier_Distributeur'      as id_calendrier,
        c.classe
    from retenus, unnest(cast(releve -> '$.Classe_Temporelle_Distributeur' as json[])) as c(classe)

    union all

    select
        occurrence_id, pdl, date_releve,
        'fournisseur',
        releve ->> '$.Id_Calendrier',
        c.classe
    from retenus, unnest(cast(releve -> '$.Classe_Temporelle' as json[])) as c(classe)
),

-- Extraction en colonnes nommées AVANT le filtre (anti-pushdown, cf. flux_r15).
extrait as (
    select
        occurrence_id, pdl, date_releve, cote, id_calendrier,
        classe ->> '$.Classe_Mesure'             as classe_mesure,
        classe ->> '$.Sens_Mesure'               as sens_mesure,
        classe ->> '$.Id_Classe_Temporelle'      as classe_temporelle,
        cast(classe ->> '$.Valeur' as bigint)    as valeur
    from classes
)

select
    {{ mint_releve_id("'flux_R15'", "pdl", "(date_releve at time zone 'Europe/Paris')", "false") }} as releve_id,
    occurrence_id,
    pdl,
    date_releve,
    cote,
    id_calendrier,
    extrait.classe_temporelle,
    correspondance.cadran,
    'index'                                        as grandeur,
    'kWh'                                          as unite,
    valeur
from extrait
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    -- upper : le pivot historique comparait en minuscules (lower(classe) = cadran).
    on correspondance.classe_temporelle = upper(extrait.classe_temporelle)
where classe_mesure = '1' and sens_mesure = '0'
