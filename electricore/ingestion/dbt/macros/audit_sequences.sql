-- Brique commune d'audit de séquences Enedis (#645, PRD #644 ; réutilisée telle quelle
-- par le relais de flux #646 via import dbt package local).
--
-- SEUL lieu où vivent les règles de nomenclature Enedis : extraction du *numéro de
-- séquence* et de la *clé de séquence* depuis le nom du zip, et du XML atterri (#649) (glossaire, `CONTEXT.md`
-- « Complétude des flux »), propres à chaque type de flux (guides SGE) :
--   C15/R15 = (contrat, DIR) ; R17 = destinataire×contrat (pas de segment DIR —
--   nomenclature constatée sur les dépôts Enargia 2023→2026 :
--   `ENEDIS_R17_<EIC destinataire>_<contrat>_NNNNN_<horodate>`) ; F15 = destinataire×
--   contrat×DIR×type_facture×fréquence×type_client ; F12 = destinataire×contrat×DIR ;
--   C12 = contrat ; X12/X13 = destinataire×code_flux — le segment `<num_contrat>` ajouté
--   au nom par GUI.0322 v2.5.0 (07/05/2026) est optionnel et HORS clé (§5.1.1 : séquence
--   propre au couple destinataire × flux ; pas de faux trou à la bascule, #762) ;
--   R151 = abonnement (compteur
--   INTER-zips, hors macro — la
--   caller ingestion le traite dans sa propre CTE, cf. `models/marts/audit_sequences.sql`).
--
-- Paramètres :
--   relation    : relation déjà UNIONÉE (une ligne par document), portant une colonne
--                 `flux` (code flux Enedis : 'C15'/'R15'/'R17'/'F15'/'F12'/'R151'/'C12'/
--                 'X12'/'X13') — convention fixe, pas un paramètre (le caller construit
--                 l'union avec ce nom de colonne).
--   colonne_zip : nom de la colonne portant le nom de l'archive (`_source_zip` côté
--                 ingestion — même colonne côté relais #646).
--   colonne_xml : OPTIONNELLE (#649) — nom de la colonne portant le nom du XML atterri
--                 (`file_name` côté ingestion). Second témoin : pour les flux XML à archive
--                 multiple, le numéro de séquence figure aussi dans le nom des fichiers
--                 internes (`…_<seq>_FA.xml`, `…_<seq>_FL_XXXXX_YYYYY.xml`,
--                 `…_<seq>_XXXXX_YYYYY.xml` — guides SGE §« Règles de nommage »). Un
--                 numéro vu dans le nom d'un XML est REÇU, quel que soit le zip retenu par
--                 le merge dlt sur `file_name` → éteint les faux trous de re-livraison
--                 (même XML re-livré dans un zip au nom tronqué). Le relais (#646) n'a que
--                 des noms de zips : il appelle sans ce paramètre, comportement inchangé.
--
-- Publications ponctuelles (R64, R67) HORS CHAMP : séquence toujours figée à 00001 —
-- ne pas les unioner dans `relation` (pas de règle ici, un flux inconnu du dict `regles`
-- retombe sur `nom_reconnu = false`, ce qui produirait de faux `nom_non_reconnu` sur des
-- publications ponctuelles jamais nommées selon ces règles).
--
-- Sortie : une ligne par anomalie — (flux, cle_sequence, type_anomalie, seq_ou_plage) :
--   - 'trou' : numéro absent ENTRE deux numéros observés d'une même clé de séquence.
--     Découpage en SEGMENTS d'abord (un segment casse quand le numéro repart en
--     arrière — redémarrage légitime, type F15/bascule Ginko v2) : un trou n'est
--     détecté qu'AU SEIN d'un segment, jamais à la jointure de deux segments.
--   - 'queue_inverifiable' : le numéro le plus RÉCENT (chronologiquement, via
--     l'horodate du nom de zip) d'une clé — jamais déclaré sain, un trou n'est
--     constatable qu'entre deux numéros observés (le suivant n'est pas encore arrivé).
--     Un témoin XML n'a pas d'horodate propre : il hérite de celle de son zip, sinon
--     (zip tronqué) de celle du numéro voisin de la même clé — sans casser segments ni queue.
--   - 'nom_non_reconnu' : nom de zip qui ne correspond à aucune règle connue pour son
--     flux — jamais ignoré en silence.
{% macro audit_sequences(relation, colonne_zip, colonne_xml=none) %}

{#- Queue d'un nom de XML (après le numéro de séquence) : `_FA`/`_FR`/`_FT` (hors
    numérotation, facturation), `_FL`/`_FX_XXXXX_YYYYY` (détail facturation) ou
    `_XXXXX_YYYYY` (C15/R15/C12/X12/X13). X12/X13 : le guide place un `<num_contrat>`
    avant la séquence, absent des noms de zip constatés — segment rendu optionnel. #}
{%- set queue_xml = '(_F[A-Z]|_F[A-Z]_[0-9]{5}_[0-9]{5}|_[0-9]{5}_[0-9]{5})$' -%}

{%- set regles = {
    'C15':  {'pattern': '^[^_]+_C15_[^_]+_([^_]+)_([^_]+)_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_C15_[^_]+_([^_]+)_([^_]+)_([0-9]{5})' ~ queue_xml,
             'cle': '\\1|\\2', 'seq': '\\3'},
    'R15':  {'pattern': '^[^_]+_R15_[^_]+_([^_]+)_([^_]+)_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_R15_[^_]+_([^_]+)_([^_]+)_([0-9]{5})' ~ queue_xml,
             'cle': '\\1|\\2', 'seq': '\\3'},
    'R17':  {'pattern': '^[^_]+_R17_([^_]+)_([^_]+)_([0-9]{5})_[0-9]+$',
             'cle': '\\1|\\2', 'seq': '\\3'},
    'F15':  {'pattern': '^[^_]+_F15_([^_]+)_([^_]+)_([^_]+)_([^_]+)_([^_]+)_([^_]+)_[^_]+_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_F15_([^_]+)_([^_]+)_([^_]+)_([^_]+)_([^_]+)_([^_]+)_[^_]+_([0-9]{5})' ~ queue_xml,
             'cle': '\\1|\\2|\\3|\\4|\\5|\\6', 'seq': '\\7'},
    'F12':  {'pattern': '^[^_]+_F12_([^_]+)_([^_]+)_([^_]+)_([0-9]{5})_[^_]+_[^_]+_[0-9]+$',
             'xml': '^[^_]+_F12_([^_]+)_([^_]+)_([^_]+)_([0-9]{5})' ~ queue_xml,
             'cle': '\\1|\\2|\\3', 'seq': '\\4'},
    'R151': {'pattern': '^[^_]+_R151_[^_]+_[^_]+_([^_]+)_([0-9]{5})_[^_]+_[0-9]{5}_[0-9]{5}_[0-9]+$',
             'cle': '\\1', 'seq': '\\2'},
    'C12':  {'pattern': '^[^_]+_C12_[^_]+_([^_]+)_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_C12_[^_]+_([^_]+)_([0-9]{5})' ~ queue_xml,
             'cle': '\\1', 'seq': '\\2'},
    'X12':  {'pattern': '^[^_]+_X12_([^_]+)(?:_[^_]+)?_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_X12_([^_]+)(?:_[^_]+)?_([0-9]{5})' ~ queue_xml,
             'cle': '\\1', 'seq': '\\2'},
    'X13':  {'pattern': '^[^_]+_X13_([^_]+)(?:_[^_]+)?_([0-9]{5})_[0-9]+$',
             'xml': '^[^_]+_X13_([^_]+)(?:_[^_]+)?_([0-9]{5})' ~ queue_xml,
             'cle': '\\1', 'seq': '\\2'},
} -%}

with brut as (
    select
        flux,
        {{ colonne_zip }}                               as nom_zip,
        regexp_replace({{ colonne_zip }}, '\.zip$', '')  as base
        {%- if colonne_xml %},
        regexp_replace({{ colonne_xml }}, '\.xml$', '')  as base_xml
        {%- endif %}
    from {{ relation }}
),

-- Extraction par flux — reconnaissance, clé de séquence (préfixée du flux : distingue
-- nativement X12/X13, même clé destinataire) et numéro de séquence.
extraits as (
    select
        flux,
        nom_zip,
        case flux
        {%- for f, r in regles.items() %}
            when '{{ f }}' then regexp_matches(base, '{{ r.pattern }}')
        {%- endfor %}
            else false
        end as nom_reconnu,
        case flux
        {%- for f, r in regles.items() %}
            when '{{ f }}' then case when regexp_matches(base, '{{ r.pattern }}')
                then flux || '|' || regexp_replace(base, '{{ r.pattern }}', '{{ r.cle }}') end
        {%- endfor %}
        end as cle_sequence,
        case flux
        {%- for f, r in regles.items() %}
            when '{{ f }}' then case when regexp_matches(base, '{{ r.pattern }}')
                then try_cast(regexp_replace(base, '{{ r.pattern }}', '{{ r.seq }}') as integer) end
        {%- endfor %}
        end as numero_sequence,
        -- Horodate générique (dernier champ `_YYYYMMDDHHMMSS` avant `.zip`, convention
        -- Enedis stable tous flux confondus) : ordre CHRONOLOGIQUE d'arrivée, seul repère
        -- fiable pour distinguer un redémarrage (numéro qui repart en arrière dans le
        -- temps) d'un simple tri numérique (qui confondrait redémarrage et trou).
        regexp_extract(base, '_([0-9]{14})$', 1)         as horodate
        {%- if colonne_xml %},
        base_xml
        {%- endif %}
    from brut
),

-- Témoins : un numéro vu dans le nom du zip, OU (#649) dans le nom d'un XML atterri.
temoins as (
    select flux, cle_sequence, numero_sequence, horodate
    from extraits
    where nom_reconnu and cle_sequence is not null and numero_sequence is not null
    {%- if colonne_xml %}
    union all
    select * from (
        select
            flux,
            case flux
            {%- for f, r in regles.items() if 'xml' in r %}
                when '{{ f }}' then case when regexp_matches(base_xml, '{{ r.xml }}')
                    then flux || '|' || regexp_replace(base_xml, '{{ r.xml }}', '{{ r.cle }}') end
            {%- endfor %}
            end as cle_sequence,
            case flux
            {%- for f, r in regles.items() if 'xml' in r %}
                when '{{ f }}' then case when regexp_matches(base_xml, '{{ r.xml }}')
                    then try_cast(regexp_replace(base_xml, '{{ r.xml }}', '{{ r.seq }}') as integer) end
            {%- endfor %}
            end as numero_sequence,
            -- Horodate du zip porteur ; NULL si zip tronqué (placé ci-dessous).
            nullif(horodate, '') as horodate
        from extraits
    )
    where cle_sequence is not null and numero_sequence is not null
    {%- endif %}
),

-- Un témoin sans horodate (XML sous un zip tronqué) est écarté si son numéro est déjà
-- daté par un autre témoin ; sinon il hérite de l'horodate du numéro voisin (précédent,
-- à défaut suivant) de la même clé — se place entre ses voisins, ne casse ni segment ni
-- queue. Sans `colonne_xml`, toutes les horodates sont non nulles : no-op.
-- ponytail: voisin NUMÉRIQUE — peut tomber dans l'autre segment à la frontière d'un
-- redémarrage (ou en cas de numéro dupliqué) ; à affiner par segment si un tel cas est constaté.
places as (
    select
        flux, cle_sequence, numero_sequence,
        coalesce(
            horodate,
            last_value(horodate ignore nulls) over (
                partition by flux, cle_sequence order by numero_sequence
                rows between unbounded preceding and current row),
            first_value(horodate ignore nulls) over (
                partition by flux, cle_sequence order by numero_sequence
                rows between current row and unbounded following)
        ) as horodate_placee,
        horodate is null and count(horodate) over (partition by flux, cle_sequence, numero_sequence) > 0 as redondant
    from temoins
),

-- Occurrences reconnues, dédoublonnées par (flux, clé, numéro) : une re-livraison sous
-- un nom de zip différent pour le même numéro ne doit pas se compter deux fois.
reconnus as (
    select distinct flux, cle_sequence, numero_sequence, horodate_placee as horodate
    from places
    where not redondant
),

ordonnes as (
    select
        *,
        lag(numero_sequence) over (partition by flux, cle_sequence order by horodate, numero_sequence) as seq_precedent
    from reconnus
),

-- Segments : un nouveau segment démarre dès que le numéro repart en arrière par rapport
-- au précédent (chronologiquement) — redémarrage légitime (F15/Ginko v2), pas un trou.
segments as (
    select
        *,
        sum(case when seq_precedent is not null and numero_sequence < seq_precedent then 1 else 0 end)
            over (partition by flux, cle_sequence order by horodate, numero_sequence rows unbounded preceding) as segment_id
    from ordonnes
),

trous as (
    select
        flux,
        cle_sequence,
        'trou' as type_anomalie,
        lpad(cast(precedent + 1 as varchar), 5, '0')
            || case when numero_sequence - precedent > 2
                    then '-' || lpad(cast(numero_sequence - 1 as varchar), 5, '0')
                    else '' end                                                       as seq_ou_plage
    from (
        select
            flux, cle_sequence, numero_sequence,
            lag(numero_sequence) over (partition by flux, cle_sequence, segment_id order by numero_sequence) as precedent
        from segments
    )
    where precedent is not null and numero_sequence - precedent > 1
),

-- Queue : le numéro le plus RÉCENT (horodate desc) de chaque clé — jamais numériquement
-- le plus grand (un redémarrage a un numéro plus petit mais plus récent : c'est LUI la
-- vraie queue invérifiable, pas le dernier numéro de l'ancien segment).
queues as (
    select flux, cle_sequence, 'queue_inverifiable' as type_anomalie, lpad(cast(numero_sequence as varchar), 5, '0') as seq_ou_plage
    from (
        select flux, cle_sequence, numero_sequence,
               row_number() over (partition by flux, cle_sequence order by horodate desc, numero_sequence desc) as rn
        from reconnus
    )
    where rn = 1
),

non_reconnus as (
    select flux, cast(null as varchar) as cle_sequence, 'nom_non_reconnu' as type_anomalie, nom_zip as seq_ou_plage
    from extraits
    where not nom_reconnu
)

select * from trous
union all
select * from queues
union all
select * from non_reconnus

{% endmacro %}


-- Data test générique (severity: warn côté schema.yml) : 0 anomalie ACTIONNABLE attendue.
-- `queue_inverifiable` est exclue : la queue est l'état permanent de toute séquence ouverte
-- (il y a toujours un dernier numéro reçu), pas une anomalie — la compter ferait tirer le
-- warn à chaque build et noierait les vrais trous. Un fichier perdu en queue se déclarera
-- de lui-même comme trou encadré à l'arrivée du numéro suivant ; la queue reste visible
-- dans la vue pour la consultation (« jusqu'où ai-je vérifié ? »).
{% test aucune_anomalie(model) %}
select * from {{ model }} where type_anomalie != 'queue_inverifiable'
{% endtest %}
