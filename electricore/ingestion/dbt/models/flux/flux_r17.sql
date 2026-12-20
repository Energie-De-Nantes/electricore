-- Linéarisation R17 (index et consommations C2-C4, #647) : copie matérialisée de la
-- couche longue `int_r17__index_par_classe` (ADR-0061, #820). Le R17 est long par nature
-- (types de mesure d'unités distinctes, classes TURPE HTA/BT>36) : pas de pivot sur les
-- cadrans, la table garde le grain (relevé × type de mesure × classe temporelle) pour le
-- loader `r17()` et `GET /flux/r17`.
select * from {{ ref('int_r17__index_par_classe') }}
