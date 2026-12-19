-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index ; énergie à venir avec le R67). R151 seul pour l'instant.
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index) + côté + calendrier +
-- classe, unique (test singulier assert_mesures_par_classe_cle_unique). Une re-livraison
-- est dédoublonnée comme dans `releves` : la livraison la plus récente par relevé.
-- Une classe sans cadran côté distributeur est signalée par le test warn
-- assert_mesures_par_classe_sans_cadran_distributeur.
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
