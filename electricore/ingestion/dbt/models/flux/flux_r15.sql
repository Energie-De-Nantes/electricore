-- Linéarisation R15 : une ligne par RELEVÉ, index par cadran en colonnes.
--
-- Index : Classe_Mesure = 1 (index cumulé) et Sens_Mesure = 0 (soutirage). Agrégation
-- conditionnelle sur le DOMAINE FERMÉ des 7 cadrans (cf. flux_r151) : contrat de
-- colonnes stable pour les loaders core. Extraction en colonnes nommées AVANT le filtre
-- (anti-pushdown).
--
-- Fidélité au guide GUI.0292 v3.0.4 (#753) :
-- - grille : Classe_Temporelle_Distributeur (base de facturation Enedis) quand elle
--   existe, REPLI sur Classe_Temporelle (grille fournisseur) sinon — le bloc distributeur
--   est absent au niveau d'ouverture aux services 0 (non communicants), où seule la grille
--   fournisseur porte les index du compteur (même repli que flux_r67, ADR-0047) ;
-- - calendriers : Id_Calendrier_Distributeur → id_calendrier_distributeur, Id_Calendrier
--   (calendrier FOURNISSEUR) → id_calendrier_fournisseur ;
-- - rectification : un relevé réémis en Statut_Releve = ANNULE porte l'Id_Releve du
--   relevé qu'il annule ; les deux sont écartés (le RECTIFICATIF, nouvel Id_Releve, reste).

-- Identité (ADR-0028, #232) : releve_id = CLÉ MÉTIER déterministe
-- (source|pdl|date|discriminant), stable sur re-livraison. R15 porte un Id_Releve
-- natif (provenance → id_releve) et un Nature_Index (REEL/ESTIME → nature canonique).
-- L'id d'occurrence fichier du staging (instable) reste exposé en provenance
-- forensique `occurrence_id`.
with flat as (
    select
        releve_id as occurrence_id,
        pdl,
        cast(releve ->> '$.Date_Releve' as timestamptz) as date_releve,
        releve ->> '$.Id_Releve'                       as id_releve,
        releve ->> '$.Nature_Index'                    as nature_index_source,
        releve ->> '$.Id_Calendrier_Distributeur'      as id_calendrier_distributeur,
        releve ->> '$.Id_Calendrier'                   as id_calendrier_fournisseur,
        releve ->> '$.Statut_Releve'                   as statut_releve,
        releve ->> '$.Ref_Situation_Contractuelle'     as ref_situation_contractuelle,
        releve ->> '$.Type_Compteur'                   as type_compteur,
        releve ->> '$.Motif_Releve'                    as motif_releve,
        releve ->> '$.Ref_Demandeur'                   as ref_demandeur,
        releve ->> '$.Id_Affaire'                      as id_affaire,
        unite
    from {{ ref('stg_r15') }}
),

classes as (
    select releve_id as occurrence_id, c.classe
    from {{ ref('stg_r15') }},
        unnest(cast(coalesce(
            releve -> '$.Classe_Temporelle_Distributeur',
            releve -> '$.Classe_Temporelle'
        ) as json[])) as c(classe)
),

extrait as (
    select
        occurrence_id,
        classe ->> '$.Classe_Mesure'               as classe_mesure,
        classe ->> '$.Sens_Mesure'                 as sens_mesure,
        lower(classe ->> '$.Id_Classe_Temporelle') as cadran,
        cast(classe ->> '$.Valeur' as bigint)      as valeur
    from classes
),

filtre as (
    select occurrence_id, cadran, valeur
    from extrait
    where classe_mesure = '1' and sens_mesure = '0'
),

cadrans as (
    select
        occurrence_id,
        {{ pivot_cadrans() }}
    from filtre
    group by occurrence_id
)

select
    {{ mint_releve_id("'flux_R15'", "pdl", "(date_releve at time zone 'Europe/Paris')", "false") }} as releve_id,
    id_releve,
    {{ nature_depuis_nature_index("nature_index_source") }}          as nature_index,
    -- Forme résiduelle descendue du loader (ADR-0042, #397) : `r15()` devient un SELECT *.
    -- Placeholder null FTA, littéraux source/ordre_index/unite/precision. date_releve est
    -- déjà un instant TIMESTAMPTZ (offset), rien à ré-ancrer.
    'flux_R15'              as source,
    false                  as ordre_index,
    'kWh'                  as unite,
    'kWh'                  as precision,
    cast(null as varchar)  as formule_tarifaire_acheminement,
    flat.* exclude (occurrence_id, id_releve, nature_index_source, unite),
    occurrence_id,
    cadrans.* exclude (occurrence_id)
from flat left join cadrans using (occurrence_id)
-- Écarte tout Id_Releve annulé ; l'auto-correspondance écarte aussi la ligne ANNULE elle-même.
where not exists (
      select 1 from flat as annule
      where annule.statut_releve = 'ANNULE' and annule.id_releve = flat.id_releve
  )
