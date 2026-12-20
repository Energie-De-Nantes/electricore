-- Couche longue C15 (ADR-0061, #817, reprise de #755) : une ligne par (relevé avant/après ×
-- côté × classe temporelle). TOUTES les classes sont gardées, grille distributeur ET grille
-- fournisseur, avec leur calendrier et leur cadran éventuel (seed
-- `correspondance_classe_cadran`). Un point au niveau d'ouverture 0 n'a que la grille
-- fournisseur (HPSEM, HCSEM, BASE…) : ses index sont ici, sans colonnes larges dédiées (#802).
--
-- Règles propres au flux, appliquées ici une fois :
-- - première publication (renvois écartés, #740) : même prédicat que `flux_c15`
--   (macro `c15_premiere_publication`) → le long et le large gardent la même occurrence ;
-- - Code_Qualification 1 (avant) / 2 (après) ; Classe_Mesure 1 (énergie) et Sens_Mesure 0
--   (soutirage) écartent injection et autres mesures ;
-- - identité de relevé (ADR-0028) mintée comme `int_releves__c15` (date d'événement,
--   discriminant ordre_index) → `releve_id` se joint au mart `releves`.
-- Valeurs en kWh entiers au flux : pas de conversion. `flux_c15` pivote le côté distributeur.

with evenements as (
    select
        prm_id,
        file_name,
        modification_date,
        prm,
        prm ->> '$.Id_PRM'                                                  as pdl,
        prm ->> '$.Situation_Contractuelle[0].Ref_Situation_Contractuelle' as ref_situation_contractuelle,
        cast(prm ->> '$.Evenement_Declencheur[0].Date_Evenement' as timestamptz) as date_evenement,
        prm ->> '$.Evenement_Declencheur[0].Nature_Evenement'              as evenement_declencheur
    from {{ ref('stg_c15') }}
    qualify {{ c15_premiere_publication() }}
),

-- Unnest en CTE séparés (cf. flux_c15) : isole l'unnest latéral du WHERE aval.
donnees as (
    select prm_id, pdl, date_evenement, t.donnee
    from evenements,
        unnest(cast(prm -> '$.Evenement_Declencheur[0].Releves[0].Donnees_Releve' as json[])) as t(donnee)
),

classes as (
    select
        prm_id, pdl, date_evenement, donnee,
        'distributeur'                            as cote,
        donnee ->> '$.Id_Calendrier_Distributeur' as id_calendrier,
        c.classe
    from donnees,
        unnest(cast(donnee -> '$.Classe_Temporelle_Distributeur' as json[])) as c(classe)

    union all

    select
        prm_id, pdl, date_evenement, donnee,
        'fournisseur',
        donnee ->> '$.Id_Calendrier',
        c.classe
    from donnees,
        unnest(cast(donnee -> '$.Classe_Temporelle' as json[])) as c(classe)
),

-- Extraction en colonnes VARCHAR nommées AVANT tout filtre/cast (anti-pushdown, cf. flux_c15).
extrait as (
    select
        prm_id,
        pdl,
        date_evenement,
        cote,
        id_calendrier,
        donnee ->> '$.Code_Qualification'          as code_qualif,
        donnee ->> '$.Date_Releve'                 as date_releve,
        donnee ->> '$.Nature_Index'                as nature_index,
        donnee ->> '$.Id_Calendrier_Distributeur'  as id_calendrier_distributeur,
        donnee ->> '$.Id_Calendrier'               as id_calendrier_fournisseur,
        classe ->> '$.Id_Classe_Temporelle'        as classe_temporelle,
        classe ->> '$.Classe_Mesure'               as classe_mesure,
        classe ->> '$.Sens_Mesure'                 as sens_mesure,
        classe ->> '$.Unite_Mesure'                as unite,
        classe ->> '$.Valeur'                      as valeur
    from classes
),

releves as (
    select *, code_qualif = '2' as ordre_index
    from extrait
    where code_qualif in ('1', '2')
      and classe_mesure = '1'
      and sens_mesure = '0'
)

select
    {{ mint_releve_id("'flux_C15'", "pdl", "(date_evenement at time zone 'Europe/Paris')", "ordre_index") }} as releve_id,
    prm_id                                  as occurrence_id,
    pdl,
    cast(date_releve as timestamptz)        as date_releve,
    ordre_index,
    cote,
    id_calendrier,
    releves.classe_temporelle,
    correspondance.cadran,
    'index'                                 as grandeur,
    unite,
    cast(valeur as bigint)                  as valeur,
    -- Contexte du relevé (Donnees_Releve), porté pour le pivot large de `flux_c15`.
    nature_index,
    id_calendrier_distributeur,
    id_calendrier_fournisseur
from releves
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    on correspondance.classe_temporelle = upper(releves.classe_temporelle)
