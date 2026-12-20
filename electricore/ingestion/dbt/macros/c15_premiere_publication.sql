-- Renvoi d'événement C15 (glossaire ingestion, #740) : Enedis ré-émet parfois un
-- événement déjà publié avec la situation *au moment de l'extraction* (MES renvoyée
-- « RESILIE »). Ce n'est pas une correction → la PREMIÈRE publication fait foi, à
-- l'inverse de `flux_affaires`/R64 (la plus récente gagne). file_name puis prm_id
-- départagent à égalité de date de publication (déterminisme). Le brut conserve les renvois.
--
-- Prédicat de QUALIFY partagé par `flux_c15` (large) et `int_c15__index_par_classe` (long,
-- ADR-0061) : les deux gardent la même occurrence de PRM. Colonnes attendues dans le scope :
-- pdl, ref_situation_contractuelle, date_evenement, evenement_declencheur,
-- modification_date, file_name, prm_id.
{% macro c15_premiere_publication() %}
    row_number() over (
        partition by pdl, ref_situation_contractuelle, date_evenement, evenement_declencheur
        order by modification_date asc, file_name asc, prm_id asc
    ) = 1
{% endmacro %}
