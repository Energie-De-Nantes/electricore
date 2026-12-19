-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index ; énergie à venir avec le R67).
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index) + côté + calendrier +
-- classe, unique (test singulier assert_mesures_par_classe_cle_unique). Chaque flux garde
-- sa règle de dédoublonnage dans sa propre CTE, avant l'union.
-- Une classe sans cadran côté distributeur est signalée par le test warn
-- assert_mesures_par_classe_sans_cadran_distributeur.

-- R151 : une re-livraison est dédoublonnée comme dans `releves` (livraison la plus récente).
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

-- C15 (#817) : renvois déjà écartés dans la couche longue (première publication, même
-- prédicat que `flux_c15`). Reste deux événements distincts d'un même PDL au même instant,
-- qui partagent l'identité de relevé : on garde une seule occurrence, départagée de façon
-- déterministe par occurrence_id (ordre de nom de fichier) ; `releves` n'a pas
-- d'occurrence_id C15, les deux peuvent donc retenir des occurrences différentes.
c15 as (
    select
        'C15'       as flux,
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
    from {{ ref('int_c15__index_par_classe') }}
    qualify dense_rank() over (partition by releve_id order by occurrence_id) = 1
)

select * from r151
union all
select * from c15
