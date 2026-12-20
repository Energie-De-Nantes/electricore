-- Clé du mart des mesures par classe temporelle (ADR-0061, #813) : une ligne par
-- (mesure, côté, calendrier, classe). Le test échoue (lignes renvoyées) sur un doublon.

select
    flux,
    mesure_id,
    cote,
    id_calendrier,
    classe_temporelle,
    count(*) as n
from {{ ref('mesures_par_classe') }}
group by all
having count(*) > 1
