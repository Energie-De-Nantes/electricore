-- Couche longue R17 (index et consommations C2-C4, #647 ; convention ADR-0061, #820) :
-- une ligne par (relevé, type de mesure, classe temporelle), avec les colonnes de la
-- couche longue : identité de relevé `releve_id` (ADR-0028), `cote`, `id_calendrier`,
-- `classe_temporelle` et `cadran` éventuel (seed `correspondance_classe_cadran` ; NULL si
-- la classe n'y est pas, ex. JA, HPDemiSaison ; Pointe → pointe). `flux_r17` en est la copie
-- matérialisée ; le mart `mesures_par_classe` en lit l'énergie active (EA).
--
-- Pourquoi pas le pivot sur le domaine fermé des cadrans (flux_r15/r151) : les classes
-- R17 sont celles du TURPE HTA/BT>36 (Pointe, HPH, HCH, HPE, HCE, demi-saisons, JA…) et
-- chaque relevé porte plusieurs types de mesure (EA active, ER réactive, DD/DQ
-- dépassements, PA puissance atteinte…) d'unités distinctes. Le long garde tout sans
-- table de correspondance ; un consommateur pivote ce dont il a besoin.
--
-- Grille DISTRIBUTEUR seule (Donnees_Par_Type_Mesure). La grille fournisseur
-- (Donnees_Par_Type_Mesure_Fournisseur, optionnelle, classes libres + Correspondance_Index)
-- reste dans le brut — à exposer par la recette « ajouter un champ » le jour où un
-- consommateur la demande.
--
-- Index et consommation d'une même classe s'apparient sur (type de mesure, classe) en
-- FULL JOIN : l'index est optionnel au XSD (minOccurs=0), la conso obligatoire, mais
-- aucune ligne n'est perdue si l'un manque. Choice Index / Index_Phase : seul `Index`
-- (xsd:decimal) est exposé ; Index_Phase (par phase) reste dans le brut.
-- Extraction en colonnes nommées dans des CTE avant tout filtre (anti-pushdown).

with releves as (
    select
        releve_id                                                as occurrence_id,
        pdl,
        releve ->> '$.Id_PRM'                                    as id_prm_releve,
        id_historique,
        type_prm,
        num_sous_lot,
        cast(date_sous_lot as date)                              as date_sous_lot,
        segment,
        releve ->> '$.Numero_Installation_De_Comptage'           as numero_installation_de_comptage,
        releve ->> '$.Tarif_Souscrit'                            as tarif_souscrit,
        releve ->> '$.Code_Structure_Fournisseur'                as code_structure_fournisseur,
        cast(releve ->> '$.Type_Programmation_Compteur' as bigint) as type_programmation_compteur,
        releve ->> '$.Statut_Mesure'                             as statut_mesure,
        releve ->> '$.Nature_Mesure'                             as nature_mesure,
        releve ->> '$.Motif_Rectif'                              as motif_rectif,
        releve ->> '$.Motif_Releve_Precedent'                    as motif_releve_precedent,
        releve ->> '$.Nature_Index_Precedents'                   as nature_index_precedents,
        releve ->> '$.Motif_Releve_Nouveau'                      as motif_releve_nouveau,
        releve ->> '$.Nature_Index_Nouveaux'                     as nature_index_nouveaux,
        cast(releve ->> '$.Date_Debut_Mesure' as date)           as date_debut,
        cast(releve ->> '$.Date_Fin_Mesure' as date)             as date_fin,
        cast(releve -> '$.Donnees_Par_Type_Mesure' as json[])    as types_mesure
    from {{ ref('stg_r17') }}
),

types as (
    select
        occurrence_id,
        occurrence_id || '#' || generate_subscripts(types_mesure, 1) as type_id,
        unnest(types_mesure)                                         as tm
    from releves
),

types_flat as (
    select
        occurrence_id,
        type_id,
        tm ->> '$.Type_Mesure'                                   as type_mesure,
        tm ->> '$.Unite_Mesure'                                  as unite_mesure,
        cast(tm -> '$.Conso_Par_Classe_Temporelle' as json[])    as consos,
        cast(tm -> '$.Index_Par_Classe_Temporelle' as json[])    as indexes
    from types
),

consos as (
    select
        type_id,
        c.conso ->> '$.Classe_Temporelle'                        as classe_temporelle,
        cast(c.conso ->> '$.Quantite_Mesure' as bigint)          as quantite
    from types_flat, unnest(consos) as c(conso)
),

indexes as (
    select
        type_id,
        i.idx ->> '$.Classe_Temporelle'                          as classe_temporelle,
        cast(i.idx ->> '$.Valeur_Forfait' as bigint)             as valeur_forfait,
        cast(i.idx ->> '$.Index[0].Index_Precedent' as double)   as index_precedent,
        cast(i.idx ->> '$.Index[0].Index_Nouveau' as double)     as index_nouveau
    from types_flat, unnest(indexes) as i(idx)
),

mesures as (
    select * from consos full join indexes using (type_id, classe_temporelle)
)

select
    -- Identité du relevé (ADR-0028) : PDL + fin de période, date BRUTE (convention
    -- début/fin de journée non documentée par le guide, fiche R17). Commune à tous les
    -- types de mesure et à toutes les publications (INITIAL, ANNULE, RECTIFICATIF).
    {{ mint_releve_id("'flux_R17'", "releves.pdl", "releves.date_fin", "null") }} as releve_id,
    releves.* exclude (types_mesure),
    types_flat.type_mesure,
    types_flat.unite_mesure,
    -- Grille distributeur seule, sans code calendrier dans le flux (Tarif_Souscrit = FTA).
    'distributeur'                as cote,
    cast(null as varchar)         as id_calendrier,
    mesures.classe_temporelle,
    correspondance.cadran,
    mesures.quantite,
    mesures.valeur_forfait,
    mesures.index_precedent,
    mesures.index_nouveau,
    'flux_R17' as source
from mesures
join types_flat using (type_id)
join releves using (occurrence_id)
left join {{ ref('correspondance_classe_cadran') }} as correspondance
    -- upper : le XSD écrit « Base » là où le seed porte le code BASE.
    on correspondance.classe_temporelle = upper(mesures.classe_temporelle)
