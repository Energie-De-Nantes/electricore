-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index ; énergie R67, #818). R151, R64 (#815), R15 (#816), C15 (#817),
-- R67 (#818) et R17 (#820).
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index, `periode_id` ADR-0047
-- pour les énergies R67, qui portent aussi `debut`/`fin`) + côté + calendrier +
-- classe, unique (test singulier assert_mesures_par_classe_cle_unique). Chaque flux
-- applique SA règle de dédoublonnage dans son bloc, avant l'union (jamais de qualify
-- global). Une classe sans cadran côté distributeur est signalée par le test warn
-- assert_mesures_par_classe_sans_cadran_distributeur.
--
-- R64 : table brute OPTIONNELLE (prestation M023 à la demande). Son bloc n'est unioné que
-- si `raw_r64` existe ; la dépendance dbt est déclarée hors du `if` (sinon dbt refuse le
-- `ref` conditionnel). Le runner sélectionne le mart SANS ses ancêtres (`+flux_*` les
-- tire déjà) pour ne pas bâtir `stg_r64` sur une source absente.
{%- set int_r64 = ref('int_r64__index_par_classe') %}
{%- set src_r64 = source('flux_raw', 'raw_r64') %}
{%- set r64_present = execute and adapter.get_relation(
        database=src_r64.database, schema=src_r64.schema, identifier=src_r64.identifier) is not none %}
-- R15 : même motif optionnel que le R64 (#816).
{%- set int_r15 = ref('int_r15__index_par_classe') %}
{%- set src_r15 = source('flux_raw', 'raw_r15') %}
{%- set r15_present = execute and adapter.get_relation(
        database=src_r15.database, schema=src_r15.schema, identifier=src_r15.identifier) is not none %}
-- C15 : même motif optionnel que le R64 (#817).
{%- set int_c15 = ref('int_c15__index_par_classe') %}
{%- set src_c15 = source('flux_raw', 'raw_c15') %}
{%- set c15_present = execute and adapter.get_relation(
        database=src_c15.database, schema=src_c15.schema, identifier=src_c15.identifier) is not none %}
-- R67 : même motif optionnel que le R64 (#818) ; colonnes `debut`/`fin` propres aux
-- énergies, d'où l'union finale `by name`.
{%- set int_r67 = ref('int_r67__energie_par_classe') %}
{%- set src_r67 = source('flux_raw', 'raw_r67') %}
{%- set r67_present = execute and adapter.get_relation(
        database=src_r67.database, schema=src_r67.schema, identifier=src_r67.identifier) is not none %}
-- R17 : même motif optionnel que le R64 (#820) ; pas de PRM C2-C4 → jamais de R17.
{%- set int_r17 = ref('int_r17__index_par_classe') %}
{%- set src_r17 = source('flux_raw', 'raw_r17') %}
{%- set r17_present = execute and adapter.get_relation(
        database=src_r17.database, schema=src_r17.schema, identifier=src_r17.identifier) is not none %}

-- R151 : une re-livraison est dédoublonnée comme dans `releves` (la livraison la plus
-- récente par relevé).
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
)
{%- if r64_present %},

-- R64 : déjà dédoublonné par sa couche longue (livraison la plus récente, entière).
r64 as (
    select
        'R64'       as flux,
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
    from {{ int_r64 }}
)
{%- endif %}
{%- if r15_present %},

-- R15 (#816) : relevés annulés et consommations déjà écartés par la couche longue ;
-- re-livraison dédoublonnée comme dans `releves` (livraison la plus récente par relevé).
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
    from {{ int_r15 }}
    qualify dense_rank() over (partition by releve_id order by occurrence_id desc) = 1
)
{%- endif %}
{%- if c15_present %},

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
    from {{ int_c15 }}
    qualify dense_rank() over (partition by releve_id order by occurrence_id) = 1
)
{%- endif %}
{%- if r67_present %},

-- Dédup re-livraison R67 (règle de flux_r67, ADR-0047) : par (période, grille), la
-- livraison la plus récente (modification_date SFTP, puis dateCreation Enedis).
r67_occurrences as (
    select
        *,
        max(date_creation) over (partition by occurrence_id, periode_id, code_grille) as date_creation_occurrence
    from {{ int_r67 }}
),

r67 as (
    select
        'R67'        as flux,
        periode_id   as mesure_id,
        occurrence_id,
        pdl,
        debut,
        fin,
        grandeur,
        cote,
        id_calendrier,
        classe_temporelle,
        cadran,
        unite,
        valeur
    from r67_occurrences
    qualify dense_rank() over (
        partition by periode_id, code_grille
        order by modification_date desc, date_creation_occurrence desc, occurrence_id desc
    ) = 1
)
{%- endif %}
{%- if r17_present %},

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
    from {{ int_r17 }}
    where type_mesure = 'EA'
      and statut_mesure <> 'ANNULE'
      and index_nouveau is not null
    qualify dense_rank() over (
        partition by releve_id order by statut_mesure = 'RECTIFICATIF' desc, occurrence_id desc
    ) = 1
)
{%- endif %}

select * from r151
{%- if r64_present %}
union all by name
select * from r64
{%- endif %}
{%- if r15_present %}
union all by name
select * from r15
{%- endif %}
{%- if c15_present %}
union all by name
select * from c15
{%- endif %}
{%- if r17_present %}
union all by name
select * from r17
{%- endif %}
{%- if r67_present %}
union all by name
select * from r67
{%- else %}
-- Sans R67, mêmes colonnes (bornes de période des énergies, vides).
union all by name
select cast(null as date) as debut, cast(null as date) as fin where false
{%- endif %}
