-- Linéarisation C12 : spine contractuelle C4 avec puissances TURPE pivotées en
-- colonnes (ADR-0051, issues #344 et #758).
--
-- Grain : une ligne par (PRM, Type_Evenement, Situation_Contractuelle). Un fichier C12
-- porte plusieurs PRM ; un PRM porte un bloc Type_Evenement par Date_Evenement distincte
-- (GUI.0129 §2.2.5 : une affaire en cours retient les événements, qui arrivent ensuite
-- en plusieurs blocs) ; un bloc porte une ou plusieurs situations contractuelles. Aucun
-- n'est écarté (#758 : seul le premier bloc / la première situation étaient lus).
--
-- Doublons entre livraisons (#758) : Enedis reprend parfois à l'identique le dernier bloc
-- d'un PRM comme premier bloc du même PRM dans le fichier du lendemain. Une situation
-- strictement identique (même PRM, même bloc Type_Evenement brut — booléens de type,
-- Date_Evenement, adresse, CAD… compris — même situation brute) n'est gardée qu'une fois :
-- la PREMIÈRE publication fait foi (comme le C15, macro c15_premiere_publication). La clé
-- est le JSON brut, pas les colonnes exposées : une différence dans un champ non extrait
-- (adresse d'une modification administrative) garde les deux lignes. Le brut conserve tout.
--
-- Natures d'événement : cumulables dans un même événement (MES + CTF + CPS…) → liste
-- `natures_evenement` (ordre du document). `xml_vers_dict` rend une feuille unique en
-- scalaire et une feuille répétée en tableau : les deux formes sont normalisées en liste.
--
-- Pas de Segment_Clientele natif dans le XSD C12 : le segment (C2/C3/C4) est inféré
-- en aval depuis domaine_de_tension et option_tarifaire_turpe.
--
-- Pivot puissances : classe → cadran par le seed `correspondance_classe_cadran` (ADR-0061 :
-- HPE→hpb, HCE→hcb, Pointe→pointe), colonnes depuis la var `cadrans_releve` (base →
-- `puissance_souscrite_kva`, convention C5). Classes HTA sans cadran (HPDemiSaison,
-- HCDemiSaison, JA, PM) → non pivotées, gardées dans le brut.

with blocs as (
    select
        modification_date,
        file_name,
        prm_id,
        prm ->> '$.Identifiant' as pdl,
        prm_id || '#' || generate_subscripts(blocs, 1) as bloc_id,
        unnest(blocs) as bloc
    from (
        select modification_date, file_name, prm_id, prm, cast(prm -> '$.Type_Evenement' as json[]) as blocs
        from {{ ref('stg_c12') }}
    )
),

situations as (
    select
        modification_date,
        file_name,
        pdl,
        bloc,
        bloc_id || '#' || generate_subscripts(situations, 1) as situation_id,
        unnest(situations) as situation
    from (
        select *, cast(bloc -> '$.Situation_Contractuelle' as json[]) as situations
        from blocs
    )
),

-- CTE isolé avant le filtre (discipline anti-pushdown-sous-unnest, comme flux_c15).
situations_uniques as (
    select *
    from situations
    qualify row_number() over (
        partition by pdl, cast(bloc as varchar), cast(situation as varchar)
        order by modification_date asc, file_name asc, situation_id asc
    ) = 1
),

flat as (
    select
        situation_id,
        pdl,
        cast(bloc ->> '$.Date_Evenement' as date)                                                     as date_evenement,
        -- Type de bloc (guide C12 §3.2) : « l'une des données … a été modifiée ». Seuls à
        -- distinguer une modification administrative (adresse, CAD… non extraits) d'une
        -- situation répétée à l'identique.
        cast(bloc ->> '$.Contractuel' as boolean)                                                     as type_contractuel,
        cast(bloc ->> '$.Comptage' as boolean)                                                        as type_comptage,
        cast(bloc ->> '$.Reseau' as boolean)                                                          as type_reseau,
        cast(bloc ->> '$.Administratif' as boolean)                                                   as type_administratif,
        cast(situation ->> '$.Date_Debut' as date)                                                    as date_debut,
        cast(situation ->> '$.Date_Fin' as date)                                                      as date_fin,
        cast(situation ->> '$.Synthese_Contractuelle[0].Date_De_Premiere_Mise_En_Service' as date)   as date_premiere_mise_en_service,
        case json_type(situation, '$.Evenement[0].Nature_Evenement')
            when 'ARRAY'   then cast(situation -> '$.Evenement[0].Nature_Evenement' as varchar[])
            when 'VARCHAR' then [situation ->> '$.Evenement[0].Nature_Evenement']
        end                                                                                            as natures_evenement,
        situation ->> '$.Evenement[0].Numero_Affaire'                                                 as numero_affaire,
        -- Option tarifaire TURPE
        situation ->> '$.Option_Tarifaire_TURPE_Souscrite[0].Option_Tarifaire_TURPE[0].Libelle'      as option_tarifaire_turpe,
        situation ->> '$.Profil'                                                                       as profil,
        -- Domaine de tension (porté par le bloc, depuis Alimentation_Principale, optionnel)
        bloc ->> '$.Alimentation[0].Alimentation_Principale[0].Domaine_De_Tension'                    as domaine_de_tension,
        -- Utilisateur réseau (Personne_Morale — proxy nature économique pour l'accise #226)
        situation ->> '$.Utilisateur_Reseau[0].Personne_Morale[0].Raison_Sociale'                     as raison_sociale,
        situation ->> '$.Utilisateur_Reseau[0].Personne_Morale[0].Code_APE'                           as code_ape,
        -- Classes temporelles TURPE souscrites (liste pour le pivot aval)
        cast(situation -> '$.Option_Tarifaire_TURPE_Souscrite[0].Classe_Temporelle_TURPE_Souscrite' as json[])
                                                                                                       as classes
    from situations_uniques
),

-- Unnest des classes temporelles : une ligne par (situation_id, classe) pour le pivot.
-- CTE isolé avant le WHERE (discipline anti-pushdown-sous-unnest, comme flux_c15).
classes as (
    select
        situation_id,
        correspondance.cadran,
        cast(t.classe ->> '$.Puissance_Souscrite' as bigint) as puissance_kva
    from flat,
        unnest(classes) as t(classe)
    left join {{ ref('correspondance_classe_cadran') }} as correspondance
        -- upper : le XSD écrit « Pointe » là où le seed porte le code POINTE.
        on correspondance.classe_temporelle = upper(t.classe ->> '$.Libelle')
),

puissances as (
    select
        situation_id,
        {%- for cadran in var('cadrans_releve') %}
        max(case when cadran = '{{ cadran }}' then puissance_kva end)
            as puissance_souscrite{{ '' if cadran == 'base' else '_' ~ cadran }}_kva{{ "," if not loop.last }}
        {%- endfor %}
    from classes
    group by situation_id
)

select
    * exclude (situation_id, classes),
    'flux_C12' as source
from flat left join puissances using (situation_id)
