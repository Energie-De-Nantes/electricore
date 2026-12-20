-- Linéarisation R151 : une ligne par RELEVÉ, index par cadran en colonnes.
--
-- Pivot large de la couche longue `int_r151__index_par_classe` (ADR-0061, #813) : côté
-- distributeur, sur les cadrans (core/models/cadrans.py). Agrégation conditionnelle
-- plutôt qu'un PIVOT : le contrat de colonnes des loaders core est stable quel que soit
-- le corpus (un PIVOT ne crée que les colonnes rencontrées → binder error aval sur les
-- absentes). Une classe sans cadran (ex. INCONNU) ne tombe dans aucune colonne ; elle
-- reste dans la couche longue (mart `mesures_par_classe`, test warn).

-- Identité (ADR-0028, #232) : releve_id = CLÉ MÉTIER déterministe
-- (source|pdl|date|discriminant), stable sur re-livraison. R151 (télérelevé
-- périodique) n'a pas d'Id_Releve natif → id_releve NULL, et pas de Nature_Index
-- → nature_index 'réel' par défaut. L'id d'occurrence fichier du staging
-- (fichier#position, instable, rejeté comme clé) est exposé comme provenance
-- forensique `occurrence_id`.
with flat as (
    select
        releve_id as occurrence_id,
        pdl,
        -- Date BRUTE (xs:date, convention « fin de journée ») : sert au mint de releve_id
        -- (identité stable, ADR-0028) et à la dérivation de l'instant J+1 ci-dessous.
        cast(releve ->> '$.Date_Releve' as date)       as date_releve_brute,
        releve ->> '$.Id_Calendrier_Fournisseur'       as id_calendrier_fournisseur,
        releve ->> '$.Id_Calendrier_Distributeur'      as id_calendrier_distributeur,
        releve ->> '$.Id_Affaire'                      as id_affaire,
        -- Unité normalisée en kWh au boundary (ADR-0034) : Enedis livre en Wh.
        case when unite = 'Wh' then 'kWh' else unite end as unite
    from {{ ref('stg_r151') }}
),

classes as (
    -- Unité (Wh → kWh entier, ADR-0034) déjà appliquée par la couche longue.
    select occurrence_id, cadran, valeur
    from {{ ref('int_r151__index_par_classe') }}
    where cote = 'distributeur'
),

cadrans as (
    select
        occurrence_id,
        {{ pivot_cadrans() }}
    from classes
    group by occurrence_id
)

select
    -- releve_id minté sur la date BRUTE (identité stable, zéro re-hash malgré le +1j).
    {{ mint_releve_id("'flux_R151'", "pdl", "date_releve_brute", "false") }} as releve_id,
    cast(null as varchar)                                              as id_releve,
    cast('réel' as varchar)                                           as nature_index,
    -- date_releve = INSTANT minuit Paris du jour J+1 (ADR-0042) : la conversion « fin de
    -- journée → début de journée » (le +1j, ADR-0003) devient la conversion NATIVE de R151,
    -- posée au boundary flux_r151 comme R64 fait son ancrage. Après ça R151 ≡ R64 (une seule
    -- convention « début de journée » en aval). Le mart `releves` ne ré-applique plus le +1j.
    timezone('Europe/Paris', date_releve_brute::timestamp + interval '1 day') as date_releve,
    -- Forme résiduelle descendue du loader (ADR-0042, #395) : `r151()` devient un SELECT *.
    'flux_R151'                                                       as source,
    false                                                             as ordre_index,
    cast(null as varchar)                                             as ref_situation_contractuelle,
    cast(null as varchar)                                             as formule_tarifaire_acheminement,
    unite                                                             as precision,
    flat.* exclude (occurrence_id, date_releve_brute),
    occurrence_id,
    cadrans.* exclude (occurrence_id)
from flat left join cadrans using (occurrence_id)
