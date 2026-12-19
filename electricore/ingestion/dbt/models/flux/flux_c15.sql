-- Linéarisation C15 : une ligne par PRM, situation contractuelle + relevés
-- avant/après pivotés en colonnes (ADR-0020, issue #124 — le flux le plus dur).
--
-- Remplace le moteur Python `parser_flux_xml` piloté par `flux.yaml` : la sélection
-- (data_fields) devient des chemins JSON, l'axe parent XPath `../Code_Qualification`
-- du DSL disparaît (après unnest, les champs du Donnees_Releve parent sont en scope,
-- la condition devient un WHERE), le pivot des cadrans devient une agrégation
-- conditionnelle sur le domaine fermé des cadrans (core/models/cadrans.py), depuis la
-- couche longue `int_c15__index_par_classe` (ADR-0061, #817).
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
        -- Plages heures creuses par saison (#756). C15 ≥ v5.1.1 (TURPE 7) : une plage par
        -- saison sous Plages_Heures_Creuses, repérée par Periode (pas par sa position).
        -- Avant : une plage unique non saisonnalisée, à plat, qui vaut toute l'année →
        -- elle remplit les deux saisons.
        {%- for saison in ['haute', 'basse'] %}
        {%- for champ, colonne in [('Id', 'id'), ('Libelle', 'libelle')] %}
        coalesce(
            list_filter(
                cast(prm -> '$.Situation_Contractuelle[0].Structure_Tarifaire[0].Plages_Heures_Creuses[0].Plage_Heures_Creuses' as json[]),
                lambda p: p ->> '$.Periode' = 'SAISON_{{ saison | upper }}'
            )[1] ->> '$.{{ champ }}_Plage_Heures_Creuses',
            prm ->> '$.Situation_Contractuelle[0].Structure_Tarifaire[0].{{ champ }}_Plage_Heures_Creuses'
        ) as {{ colonne }}_plage_hc_saison_{{ saison }},
        {%- endfor %}
        {%- endfor %}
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

-- Unnest des relevés dans son propre CTE (isole l'unnest latéral, cf. la couche longue).
donnees as (
    select
        prm_id,
        t1.donnee
    from {{ ref('stg_c15') }},
        unnest(cast(prm -> '$.Evenement_Declencheur[0].Releves[0].Donnees_Releve' as json[])) as t1(donnee)
),

-- Formule tarifaire fournisseur d'un calendrier fournisseur (#783, ADR-0059), lue sur les classes que
-- ses relevés portent : son identifiant est propre à chaque fournisseur et son libellé est
-- une saisie libre. Toute autre structure (Tempo, saisons…) et tout calendrier jamais vu
-- sur un relevé restent sans formule : vide, pas deviné.
classes_fournisseur as (
    select
        donnee ->> '$.Id_Calendrier'         as id_calendrier_situation,
        t3.classe ->> '$.Id_Classe_Temporelle' as classe
    from donnees,
        unnest(cast(donnee -> '$.Classe_Temporelle' as json[])) as t3(classe)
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

-- Relevés avant/après : pivot large du côté distributeur de la couche longue
-- `int_c15__index_par_classe` (ADR-0061, #817), sur les cadrans (core/models/cadrans.py).
-- Les filtres du flux (Code_Qualification 1/2, Classe_Mesure 1, Sens_Mesure 0) et la
-- correspondance classe → cadran vivent dans la couche longue. Une classe sans cadran ne
-- tombe dans aucune colonne ; la grille fournisseur (points au niveau 0, #755) est servie
-- par le mart `mesures_par_classe`, sans colonnes larges dédiées.
releves as (
    select
        occurrence_id                                       as prm_id,
        case when ordre_index then 'apres_' else 'avant_' end as prefixe,
        cadran,
        valeur,
        date_releve,
        nature_index,
        id_calendrier_distributeur,
        id_calendrier_fournisseur
    from {{ ref('int_c15__index_par_classe') }}
    where cote = 'distributeur'
),

releves_agg as (
    select
        prm_id,
        {{ pivot_cadrans(condition_prefixe="prefixe = 'avant_' and ", alias_prefixe="avant_") }},
        {{ pivot_cadrans(condition_prefixe="prefixe = 'apres_' and ", alias_prefixe="apres_") }},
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
-- Renvoi d'événement C15 (#740) : la première publication fait foi. Prédicat partagé avec
-- la couche longue (macro `c15_premiere_publication`) : le long et le large écartent les
-- mêmes renvois.
qualify {{ c15_premiere_publication() }}
