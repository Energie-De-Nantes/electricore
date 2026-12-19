-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index ; énergie à venir avec le R67). R151 et R15 pour l'instant.
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index) + côté + calendrier +
-- classe, unique (test singulier assert_mesures_par_classe_cle_unique). Une re-livraison
-- est dédoublonnée comme dans `releves` : la livraison la plus récente par relevé. Chaque
-- flux applique sa règle dans sa propre CTE (pas de `qualify` global).
-- Une classe sans cadran côté distributeur est signalée par le test warn
-- assert_mesures_par_classe_sans_cadran_distributeur.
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

-- R15 (#816) : relevés annulés et consommations déjà écartés par la couche longue.
r15 as (
    select
        'R15'       as flux,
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
    from {{ ref('int_r15__index_par_classe') }}
    qualify dense_rank() over (partition by releve_id order by occurrence_id desc) = 1
)

select * from r151
union all
select * from r15
