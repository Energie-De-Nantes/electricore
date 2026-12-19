-- Classes temporelles sans cadran côté distributeur (ADR-0061, #813) : WARN, une ligne par
-- (flux, calendrier, classe) avec le nombre de valeurs et de mesures concernées (`n_releves`
-- compte les `mesure_id` : `releve_id` pour les index, `periode_id` pour le R67 ; nom gardé
-- pour les consommateurs). Une valeur ici n'est dans aucune colonne `index_*_kwh` /
-- `energie_*_kwh` : ajouter une ligne au seed `correspondance_classe_cadran` si la classe
-- correspond à un cadran.
--
-- Côté fournisseur exclu : sa liste de classes est ouverte par nature (HPSEM, HCWE…).
-- Les relevés aux index tous vides (aucune valeur distributeur, autre cause) ne sont pas
-- comptés : seules les valeurs présentes le sont.
{{ config(severity='warn') }}

select
    flux,
    id_calendrier,
    classe_temporelle,
    count(*)                  as n_valeurs,
    count(distinct mesure_id) as n_releves
from {{ ref('mesures_par_classe') }}
where cote = 'distributeur'
  and cadran is null
  and valeur is not null
group by all
