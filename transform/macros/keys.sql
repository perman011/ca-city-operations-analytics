{# The key for a name that only means something inside one city, such as a department. #}
{% macro name_key(column) -%}
    md5(city_id || '|' || {{ column }})
{%- endmacro %}
