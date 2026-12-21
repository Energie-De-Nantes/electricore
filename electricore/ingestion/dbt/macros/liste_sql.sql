-- Rend une liste de chaînes en littéraux SQL séparés par des virgules, pour un `in (...)` :
-- `liste_sql(['a', 'b'])` → `'a', 'b'` (#838).
{% macro liste_sql(valeurs) -%}
    {%- for v in valeurs %}'{{ v }}'{{ ", " if not loop.last }}{% endfor -%}
{%- endmacro %}
