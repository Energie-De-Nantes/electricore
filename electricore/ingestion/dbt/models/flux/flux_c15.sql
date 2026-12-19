-- Linéarisation C15 : une ligne par PRM, situation contractuelle + relevés
-- avant/après pivotés en colonnes (ADR-0020, issue #124 — le flux le plus dur).
--
-- Remplace le moteur Python `parser_flux_xml` piloté par `flux.yaml` : la sélection
-- (data_fields) devient des chemins JSON, l'axe parent XPath `../Code_Qualification`
-- du DSL disparaît (après unnest, les champs du Donnees_Releve parent sont en scope,
-- la condition devient un WHERE), le pivot des cadrans devient une agrégation
-- conditionnelle sur le domaine fermé des cadrans (core/models/cadrans.py).
--
-- Accès JSON tolérant (pas de cast struct géant) car le document C15 est profond.
-- `xml_vers_dict` rend tout conteneur tableau (« conteneur = liste ») → chaque
-- élément unique est indexé `[0]`.

-- Grain : une ligne par *occurrence de PRM* (prm_id = fichier + position), pas par
-- PDL. Un même PDL revient dans plusieurs fichiers C15 (un par événement) ; agréger
-- les relevés par PDL collerait le relevé le plus récent à tous ses événements. On
-- scope donc l'agrégation des relevés sur prm_id, porté par le staging.

with flat as (
    select
        prm_id,
        file_name,
        modification_date,
        prm ->> '$.Id_PRM'                                                    as pdl,
        prm ->> '$.Segment_Clientele'                                         as segment_clientele,
        prm ->> '$.Num_Depannage'                                             as num_depannage,
        prm ->> '$.Situation_Contractuelle[0].Titulaire_Contrat[0].Categorie' as categorie,
        prm ->> '$.Situation_Contractuelle[0].Etat_Contractuel'              as etat_contractuel,
        prm ->> '$.Situation_Contractuelle[0].Ref_Situation_Contractuelle'   as ref_situation_contractuelle,
        cast(prm ->> '$.Situation_Contractuelle[0].Structure_Tarifaire[0].Puissance_Souscrite' as double) as puissance_souscrite_kva,
        prm ->> '$.Situation_Contractuelle[0].Structure_Tarifaire[0].Formule_Tarifaire_Acheminement' as formule_tarifaire_acheminement,
        prm ->> '$.Situation_Contractuelle[0].Structure_Tarifaire[0].Id_Calendrier' as id_calendrier_situation,
        -- Seul champ extrait de l'adresse d'installation (#783, ADR-0059) : ni rue, ni commune.
        prm ->> '$.Adresse_Installation[0].Code_Postal'                     as code_postal,
        prm ->> '$.Dispositif_De_Comptage[0].Compteur[0].Type'              as type_compteur,
        prm ->> '$.Dispositif_De_Comptage[0].Compteur[0].Num_Serie'         as num_compteur,
        cast(prm ->> '$.Date_Derniere_Modification_FTA' as date)            as date_derniere_modification_fta,
        -- Statut de communication (épique #313) : niveau d'ouverture aux services
        -- (∈ {0,1,2}, xsd:string), porté au niveau PRM (pas Situation_Contractuelle) et
        -- sa date de bascule. Communicant ⇔ niveau ≥ 1 (cf. CONTEXT « Statut de
        -- communication »). Le bloc d'index est absent à niveau 0.
        prm ->> '$.Niveau_Ouverture_Services'                              as niveau_ouverture_services,
        cast(prm ->> '$.Date_Changement_Niveau_Ouverture_Services' as date) as date_changement_niveau_ouverture_services,
        prm ->> '$.Evenement_Declencheur[0].Nature_Evenement'              as evenement_declencheur,
        prm ->> '$.Evenement_Declencheur[0].Type_Evenement'                as type_evenement,
        cast(prm ->> '$.Evenement_Declencheur[0].Date_Evenement' as timestamptz) as date_evenement,
        prm ->> '$.Evenement_Declencheur[0].Ref_Demandeur'                 as ref_demandeur,
        prm ->> '$.Evenement_Declencheur[0].Id_Affaire'                    as id_affaire
    from {{ ref('stg_c15') }}
),

-- Unnest des relevés en deux étages, chacun dans son CTE : isole le double unnest
-- latéral du WHERE aval. Sans cette césure, l'optimiseur DuckDB pousse le prédicat
-- JSON sous l'unnest et le caste contre la mauvaise valeur (objet pré-unnest).
donnees as (
    select
        prm_id,
        t1.donnee
    from {{ ref('stg_c15') }},
        unnest(cast(prm -> '$.Evenement_Declencheur[0].Releves[0].Donnees_Releve' as json[])) as t1(donnee)
),

-- Les deux calendriers d'un relevé, étiquetés : le distributeur (*Classe_Temporelle_Distributeur*,
-- absent au niveau d'ouverture 0) et le fournisseur (*Classe_Temporelle*, seul porteur des index
-- d'un point non communicant, #755). Leurs index ne se mélangent pas (colonnes distinctes).
classes as (
    select
        prm_id,
        donnee,
        'distributeur' as calendrier,
        t2.classe
    from donnees,
        unnest(cast(donnee -> '$.Classe_Temporelle_Distributeur' as json[])) as t2(classe)
    union all
    select
        prm_id,
        donnee,
        'fournisseur' as calendrier,
        t3.classe
    from donnees,
        unnest(cast(donnee -> '$.Classe_Temporelle' as json[])) as t3(classe)
),

-- Formule tarifaire fournisseur d'un calendrier fournisseur (#783, ADR-0059), lue sur les classes que
-- ses relevés portent : son identifiant est propre à chaque fournisseur et son libellé est
-- une saisie libre. Toute autre structure (Tempo, saisons…) et tout calendrier jamais vu
-- sur un relevé restent sans formule : vide, pas deviné.
classes_fournisseur as (
    select
        donnee ->> '$.Id_Calendrier'         as id_calendrier_situation,
        classe ->> '$.Id_Classe_Temporelle' as classe
    from classes
    where calendrier = 'fournisseur'
),

formules_fournisseur as (
    select
        id_calendrier_situation,
        case
            when bool_and(classe = 'BASE') then 'base'
            when bool_and(classe in ('HP', 'HC', 'HPSEM', 'HCSEM', 'HPWE', 'HCWE')) then 'hp_hc'
        end as formule_tarifaire_fournisseur
    from classes_fournisseur
    where id_calendrier_situation is not null
    group by id_calendrier_situation
),

-- Extraction en colonnes VARCHAR nommées AVANT tout filtre/cast : le prédicat ne
-- peut plus se faufiler dans l'unnest.
extrait as (
    select
        prm_id,
        calendrier,
        donnee ->> '$.Code_Qualification'          as code_qualif,
        classe ->> '$.Classe_Mesure'               as classe_mesure,
        classe ->> '$.Sens_Mesure'                 as sens_mesure,
        lower(classe ->> '$.Id_Classe_Temporelle') as cadran,
        classe ->> '$.Valeur'                      as valeur,
        donnee ->> '$.Date_Releve'                 as date_releve,
        donnee ->> '$.Nature_Index'                as nature_index,
        donnee ->> '$.Id_Calendrier_Distributeur'  as id_calendrier_distributeur,
        donnee ->> '$.Id_Calendrier'               as id_calendrier_fournisseur
    from classes
),

releves as (
    select
        prm_id,
        case when code_qualif = '1' then 'avant_' else 'apres_' end as prefixe,
        calendrier,
        cadran,
        cast(valeur as bigint)           as valeur,
        cast(date_releve as timestamptz) as date_releve,
        nature_index,
        id_calendrier_distributeur,
        id_calendrier_fournisseur
    -- Code_Qualification : 1 = relevé avant événement, 2 = après. Classe_Mesure = 1
    -- (énergie) et Sens_Mesure = 0 (soutirage) écartent injection et autres mesures.
    from extrait
    where code_qualif in ('1', '2')
      and classe_mesure = '1'
      and sens_mesure = '0'
),

releves_agg as (
    select
        prm_id,
        {{ pivot_cadrans(condition_prefixe="calendrier = 'distributeur' and prefixe = 'avant_' and ", alias_prefixe="avant_") }},
        {{ pivot_cadrans(condition_prefixe="calendrier = 'distributeur' and prefixe = 'apres_' and ", alias_prefixe="apres_") }},
        -- Calendrier fournisseur (#755) : seules ses classes canoniques (BASE, HP/HC, 4 cadrans)
        -- sont pivotées ; Tempo, semaine/week-end… restent dans le brut. La famille dit
        -- laquelle des trois structures porte le relevé, vide sinon : à la différence de
        -- formule_tarifaire_fournisseur (HPSEM/HCSEM/HPWE/HCWE → hp_hc), la famille ne retient
        -- que les cadrans pivotés.
        {{ pivot_cadrans(condition_prefixe="calendrier = 'fournisseur' and prefixe = 'avant_' and ", alias_prefixe="avant_", grandeur="index_fournisseur") }},
        {{ pivot_cadrans(condition_prefixe="calendrier = 'fournisseur' and prefixe = 'apres_' and ", alias_prefixe="apres_", grandeur="index_fournisseur") }},
        {%- for p in ['avant_', 'apres_'] %}
        {%- set f = "filter (where calendrier = 'fournisseur' and prefixe = '" ~ p ~ "')" %}
        case
            when bool_and(cadran = 'base') {{ f }} then 'base'
            when bool_and(cadran in ('hp', 'hc')) {{ f }} then 'hp_hc'
            when bool_and(cadran in ('hph', 'hch', 'hpb', 'hcb')) {{ f }} then '4_cadrans'
        end as {{ p }}famille_cadrans_fournisseur,
        {%- endfor %}
        -- Date et nature du relevé couvrent les deux calendriers : un point sans index
        -- distributeur (niveau 0) les porte quand même, via son seul calendrier fournisseur.
        max(case when prefixe = 'avant_' then date_releve end)                as avant_date_releve,
        max(case when prefixe = 'avant_' then nature_index end)               as avant_nature_index,
        max(case when prefixe = 'avant_' then id_calendrier_distributeur end) as avant_id_calendrier_distributeur,
        max(case when prefixe = 'avant_' then id_calendrier_fournisseur end)  as avant_id_calendrier_fournisseur,
        max(case when prefixe = 'apres_' then date_releve end)                as apres_date_releve,
        max(case when prefixe = 'apres_' then nature_index end)               as apres_nature_index,
        max(case when prefixe = 'apres_' then id_calendrier_distributeur end) as apres_id_calendrier_distributeur,
        max(case when prefixe = 'apres_' then id_calendrier_fournisseur end)  as apres_id_calendrier_fournisseur
    from releves
    group by prm_id
)

select
    * exclude (prm_id, file_name, modification_date, id_calendrier_situation),
    -- Forme résiduelle descendue du loader (ADR-0042, #397) : `c15()` devient un SELECT *.
    -- Les dates sont déjà bien typées (date_evenement/avant/apres = TIMESTAMPTZ offset ;
    -- date_changement_niveau / date_derniere_modification_fta = DATE), rien à ré-ancrer.
    'flux_C15' as source,
    'kWh'      as unite,
    'kWh'      as precision
from flat
left join releves_agg using (prm_id)
left join formules_fournisseur using (id_calendrier_situation)
-- Renvoi d'événement C15 (glossaire ingestion, #740) : Enedis ré-émet parfois un
-- événement déjà publié avec la situation *au moment de l'extraction* (MES renvoyée
-- « RESILIE »). Ce n'est pas une correction → la PREMIÈRE publication fait foi, à
-- l'inverse de `flux_affaires`/R64 (la plus récente gagne). file_name départage à
-- égalité de date de publication (déterminisme). Le brut conserve les renvois.
qualify row_number() over (
    partition by pdl, ref_situation_contractuelle, date_evenement, evenement_declencheur
    order by modification_date asc, file_name asc
) = 1
