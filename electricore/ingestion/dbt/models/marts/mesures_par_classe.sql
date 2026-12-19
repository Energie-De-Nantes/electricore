-- Mesures par classe temporelle (ADR-0061, #813) : réunit les couches longues par flux,
-- une ligne par (mesure × côté × calendrier × classe), avec son cadran éventuel et sa
-- grandeur (index R151 ; énergie R67, #818).
--
-- Clé : `mesure_id` (identité de relevé ADR-0028 pour les index, `periode_id` ADR-0047
-- pour les énergies R67) + côté + calendrier + classe, unique (test singulier
-- assert_mesures_par_classe_cle_unique). Chaque flux dédoublonne sa re-livraison dans sa
-- propre CTE, avec sa règle. Une classe sans cadran côté distributeur est signalée par le
-- test warn assert_mesures_par_classe_sans_cadran_distributeur.
--
-- R67 : table brute OPTIONNELLE (prestation M023 à la demande). Son bloc n'est unioné que
-- si `raw_r67` existe ; la dépendance dbt est déclarée hors du `if` (sinon dbt refuse le
-- `ref` conditionnel). Le runner sélectionne alors le mart SANS ses ancêtres (`+flux_*`
-- les tire déjà) pour ne pas bâtir `stg_r67` sur une source absente.
{%- set int_r67 = ref('int_r67__energie_par_classe') %}
{%- set src_r67 = source('flux_raw', 'raw_r67') %}
{%- set r67_present = execute and adapter.get_relation(
        database=src_r67.database, schema=src_r67.schema, identifier=src_r67.identifier) is not none %}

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

select * from r151
{%- if r67_present %}
union all by name select * from r67
{%- else %}
-- Sans R67, mêmes colonnes (bornes de période des énergies, vides).
union all by name select cast(null as date) as debut, cast(null as date) as fin where false
{%- endif %}
