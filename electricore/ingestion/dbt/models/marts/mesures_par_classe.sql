-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index ; énergie à venir avec le R67). R151 et R17 pour l'instant.
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index) + côté + calendrier +
-- classe, unique (test singulier assert_mesures_par_classe_cle_unique). Une re-livraison
-- est dédoublonnée comme dans `releves` : la livraison la plus récente par relevé.
-- Une classe sans cadran côté distributeur est signalée par le test warn
-- assert_mesures_par_classe_sans_cadran_distributeur.
--
-- Chaque flux est un bloc CTE autonome qui porte sa propre règle de dédoublonnage.
with r151 as (
select
    'R151'      as flux,
    releve_id   as mesure_id,
    occurrence_id,
    pdl,
    date_releve,
    grandeur,
    cote,
    id_calendrier,
    classe_temporelle,
    cadran,
    unite,
    valeur
from {{ ref('int_r151__index_par_classe') }}
qualify dense_rank() over (partition by releve_id order by occurrence_id desc) = 1
),

-- R17 (#820) : index nouveau de l'énergie active (EA, kWh) de la grille distributeur ;
-- les autres types de mesure (réactive, dépassements, puissance…) n'ont pas de cadran.
-- Une publication ANNULE est écartée ; à identité de relevé égale, le RECTIFICATIF fait
-- foi, puis la livraison la plus récente.
-- ponytail: une annulation SANS rectificatif laisse l'INITIAL en place (pas d'Id_Releve
-- dans le R17 pour les relier) ; à traiter quand une donnée réelle le montre.
r17 as (
select
    'R17'       as flux,
    releve_id   as mesure_id,
    occurrence_id,
    pdl,
    -- Instant minuit Paris de la fin de période, sans ajustement : la convention
    -- début/fin de journée des bornes R17 n'est pas documentée (fiche R17).
    timezone('Europe/Paris', date_fin::timestamp) as date_releve,
    'index'     as grandeur,
    cote,
    id_calendrier,
    classe_temporelle,
    cadran,
    unite_mesure as unite,
    -- kWh entiers (floor, ADR-0034) : l'index R17 est un xsd:decimal.
    cast(floor(index_nouveau) as bigint) as valeur
from {{ ref('int_r17__index_par_classe') }}
where type_mesure = 'EA'
  and statut_mesure <> 'ANNULE'
  and index_nouveau is not null
qualify dense_rank() over (
    partition by releve_id order by statut_mesure = 'RECTIFICATIF' desc, occurrence_id desc
) = 1
)

select * from r151
union all
select * from r17
