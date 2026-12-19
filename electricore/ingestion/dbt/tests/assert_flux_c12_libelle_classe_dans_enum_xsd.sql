-- Garde-fou ADR-0051 (#344) : tout Libelle de Classe_Temporelle_TURPE_Souscrite dans
-- flux_c12 doit appartenir à l'enum XSD complet.
--
-- Les classes HTA non pivotées (HPDemiSaison, HCDemiSaison, JA, PM) sont dans l'enum et
-- passent ici (elles n'ont pas de colonne, mais elles ne sont pas « inconnues »).
-- Un Libelle hors enum = Enedis a étendu le schéma → il faut mettre à jour le pivot.
-- Le test échoue s'il renvoie des lignes.

-- Tous les blocs Type_Evenement et toutes les situations (#758), pas seulement [0][0].
with classes as (
    select
        unnest(
            prm ->> '$.Type_Evenement[*].Situation_Contractuelle[*].Option_Tarifaire_TURPE_Souscrite[*].Classe_Temporelle_TURPE_Souscrite[*].Libelle'
        ) as libelle
    from {{ ref('stg_c12') }}
)

select libelle
from classes
where libelle not in (
    'Pointe', 'HPH', 'HPDemiSaison', 'HCH', 'HCDemiSaison',
    'HPE', 'HCE', 'JA', 'Base', 'HP', 'HC', 'PM'
)
