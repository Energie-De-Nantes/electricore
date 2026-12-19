-- Linéarisation R15 autoconsommation : une ligne par RELEVÉ, énergies ea_* en colonnes.
--
-- Même source que flux_r15 (staging au grain relevé), mais on extrait les énergies de
-- la grille distributeur au lieu de l'index (Classe_Mesure 1) : consommation (classe 2
-- en soutirage, Sens_Mesure 0, energie_<cadran>_kwh), énergies autoproduite (3) et alloproduite (4) (préfixes
-- ea_autoproduite_/ea_alloproduite_). Les classes 5 et 6 existent dans la XSD mais ne
-- sont pas utilisées (GUI.0292, annexe 6.9) : non exposées. Extraction en colonnes
-- nommées avant le WHERE (anti-pushdown). Quand aucune énergie : le PIVOT ne produit
-- aucune colonne, la ligne plate est préservée par le left join.

-- Identité (ADR-0028, #232) : releve_id = CLÉ MÉTIER déterministe, Id_Releve natif
-- en provenance (id_releve), Nature_Index projeté en nature canonique. occurrence_id
-- = id d'occurrence fichier (provenance forensique).
with flat as (
    select
        releve_id as occurrence_id,
        pdl,
        cast(releve ->> '$.Date_Releve' as timestamptz) as date_releve,
        releve ->> '$.Id_Releve'                       as id_releve,
        releve ->> '$.Id_Calendrier'                   as id_calendrier,
        releve ->> '$.Id_Calendrier_Distributeur'      as id_calendrier_distributeur,
        releve ->> '$.Ref_Situation_Contractuelle'     as ref_situation_contractuelle,
        releve ->> '$.Type_Compteur'                   as type_compteur,
        releve ->> '$.Motif_Releve'                    as motif_releve,
        releve ->> '$.Id_Affaire'                      as id_affaire,
        releve ->> '$.Nature_Index'                    as nature_index_source,
        releve ->> '$.Statut_Releve'                   as statut_releve,
        releve ->> '$.Autoconsommation_Collective'     as autoconsommation_collective,
        unite
    from {{ ref('stg_r15') }}
),

classes as (
    select releve_id as occurrence_id, c.classe
    from {{ ref('stg_r15') }},
        unnest(cast(releve -> '$.Classe_Temporelle_Distributeur' as json[])) as c(classe)
),

extrait as (
    select
        occurrence_id,
        classe ->> '$.Classe_Mesure'               as classe_mesure,
        classe ->> '$.Sens_Mesure'                 as sens_mesure,
        lower(classe ->> '$.Id_Classe_Temporelle') as cadran,
        classe ->> '$.Valeur'                      as valeur
    from classes
),

ea as (
    select
        occurrence_id,
        case classe_mesure
            when '2' then 'energie_'
            when '3' then 'ea_autoproduite_index_'
            when '4' then 'ea_alloproduite_index_'
        end || cadran || '_kwh'  as ea_col,
        cast(valeur as bigint)   as valeur
    from extrait
    where classe_mesure in ('2', '3', '4')
      -- energie_* = consommation : soutirage seul (sens 0), comme flux_r15/flux_c15.
      -- L'injection (sens 1) n'a pas de colonne ici.
      and (classe_mesure <> '2' or sens_mesure = '0')
),

pivot_ea as (
    pivot ea on ea_col using first(valeur) group by occurrence_id
)

select
    {{ mint_releve_id("'flux_R15'", "pdl", "(date_releve at time zone 'Europe/Paris')", "false") }} as releve_id,
    id_releve,
    {{ nature_depuis_nature_index("nature_index_source") }}          as nature_index,
    flat.* exclude (occurrence_id, id_releve, nature_index_source),
    occurrence_id,
    pivot_ea.* exclude (occurrence_id)
from flat left join pivot_ea using (occurrence_id)
