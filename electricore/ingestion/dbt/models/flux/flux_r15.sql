-- Linéarisation R15 : une ligne par RELEVÉ, index par cadran en colonnes.
--
-- Pivot large de la couche longue `int_r15__index_par_classe` (ADR-0061, #816) sur les
-- cadrans (core/models/cadrans.py) : index Classe_Mesure = 1 (index cumulé) et
-- Sens_Mesure = 0 (soutirage). Agrégation conditionnelle (cf. flux_r151) : contrat de
-- colonnes stable pour les loaders core. Une classe sans cadran (ex. THN du calendrier
-- DN999999) ne tombe dans aucune colonne ; elle reste dans le mart `mesures_par_classe`.
-- La colonne vient du cadran du seed `correspondance_classe_cadran` (clé = code de classe
-- seul, quel que soit le côté, ADR-0061 §4) et non plus de `lower(Id_Classe_Temporelle)` :
-- HPE/HCE vont donc en hpb/hcb, y compris côté fournisseur en repli (niveau 0).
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
        (releve -> '$.Classe_Temporelle_Distributeur') is not null as grille_distributeur,
        unite
    from {{ ref('stg_r15') }}
),

-- Index par classe : couche longue `int_r15__index_par_classe` (ADR-0061, #816), qui garde
-- les deux grilles (index Classe_Mesure 1 / Sens 0, relevés annulés écartés). Le pivot
-- applique ici la règle de grille du flux : distributeur quand le relevé en porte une,
-- fournisseur sinon.
classes as (
    select classes.occurrence_id, classes.cadran, classes.valeur
    from {{ ref('int_r15__index_par_classe') }} as classes
    join flat using (occurrence_id)
    where classes.cote = case when flat.grille_distributeur then 'distributeur' else 'fournisseur' end
),

cadrans as (
    select
        occurrence_id,
        {{ pivot_cadrans() }}
    from classes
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
    flat.* exclude (occurrence_id, id_releve, nature_index_source, unite, grille_distributeur),
    occurrence_id,
    cadrans.* exclude (occurrence_id)
from flat left join cadrans using (occurrence_id)
-- Écarte tout Id_Releve annulé ; l'auto-correspondance écarte aussi la ligne ANNULE elle-même.
where not exists (
      select 1 from flat as annule
      where annule.statut_releve = 'ANNULE' and annule.id_releve = flat.id_releve
  )
