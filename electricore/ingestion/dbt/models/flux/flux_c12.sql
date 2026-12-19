-- Linéarisation C12 : spine contractuelle C4 avec puissances TURPE pivotées en
-- colonnes (ADR-0051, issues #344 et #758).
--
-- Grain : une ligne par (PRM, Type_Evenement, Situation_Contractuelle). Un fichier C12
-- porte plusieurs PRM ; un PRM porte un bloc Type_Evenement par Date_Evenement distincte
-- (GUI.0129 §2.2.5 : une affaire en cours retient les événements, qui arrivent ensuite
-- en plusieurs blocs) ; un bloc porte une ou plusieurs situations contractuelles. Aucun
-- n'est écarté (#758 : seul le premier bloc / la première situation étaient lus).
--
-- Natures d'événement : cumulables dans un même événement (MES + CTF + CPS…) → liste
-- `natures_evenement` (ordre du document). `xml_vers_dict` rend une feuille unique en
-- scalaire et une feuille répétée en tableau : les deux formes sont normalisées en liste.
--
-- Pas de Segment_Clientele natif dans le XSD C12 : le segment (C2/C3/C4) est inféré
-- en aval depuis domaine_de_tension et option_tarifaire_turpe.
--
-- Pivot puissances :
--   HPE→hpb (Heures Pleines Été = Basse saison), HCE→hcb (Heures Creuses Été = Basse saison)
--   Pointe→pointe (BTSUPLU4 et HTA, annexe 5.2 du guide)
--   Classes HTA restantes (HPDemiSaison, HCDemiSaison, JA, PM) → non mappées, gardées

with blocs as (
    select
        prm_id,
        prm ->> '$.Identifiant' as pdl,
        prm_id || '#' || generate_subscripts(blocs, 1) as bloc_id,
        unnest(blocs) as bloc
    from (
        select prm_id, prm, cast(prm -> '$.Type_Evenement' as json[]) as blocs
        from {{ ref('stg_c12') }}
    )
),

situations as (
    select
        pdl,
        bloc,
        bloc_id || '#' || generate_subscripts(situations, 1) as situation_id,
        unnest(situations) as situation
    from (
        select *, cast(bloc -> '$.Situation_Contractuelle' as json[]) as situations
        from blocs
    )
),

flat as (
    select
        situation_id,
        pdl,
        cast(bloc ->> '$.Date_Evenement' as date)                                                     as date_evenement,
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
    from situations
),

-- Unnest des classes temporelles : une ligne par (situation_id, classe) pour le pivot.
-- CTE isolé avant le WHERE (discipline anti-pushdown-sous-unnest, comme flux_c15).
classes as (
    select
        situation_id,
        t.classe ->> '$.Libelle'             as libelle,
        cast(t.classe ->> '$.Puissance_Souscrite' as bigint) as puissance_kva
    from flat,
        unnest(classes) as t(classe)
),

-- Pivot des puissances par libelle TURPE → colonnes standard cadrans.
-- HPE→hpb / HCE→hcb : convention Basse saison (ADR-0035 §1).
-- Classes HTA (HPDemiSaison, HCDemiSaison, JA, PM) : non mappées, gardées.
puissances as (
    select
        situation_id,
        max(case when libelle = 'Base'   then puissance_kva end) as puissance_souscrite_kva,
        max(case when libelle = 'HP'     then puissance_kva end) as puissance_souscrite_hp_kva,
        max(case when libelle = 'HC'     then puissance_kva end) as puissance_souscrite_hc_kva,
        max(case when libelle = 'Pointe' then puissance_kva end) as puissance_souscrite_pointe_kva,
        max(case when libelle = 'HPH'    then puissance_kva end) as puissance_souscrite_hph_kva,
        max(case when libelle = 'HCH'    then puissance_kva end) as puissance_souscrite_hch_kva,
        max(case when libelle = 'HPE'    then puissance_kva end) as puissance_souscrite_hpb_kva,
        max(case when libelle = 'HCE'    then puissance_kva end) as puissance_souscrite_hcb_kva
    from classes
    group by situation_id
)

select
    * exclude (situation_id, classes),
    'flux_C12' as source
from flat left join puissances using (situation_id)
