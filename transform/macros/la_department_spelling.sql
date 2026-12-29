{# What la_departments.csv is keyed by: the text before " - " (a tab counts too), without outer
   spaces. What follows names a team or, for a council office, a person. #}
{% macro la_department_spelling(column) -%}
    trim(split_part(replace({{ column }}, chr(9), ' - '), ' - ', 1))
{%- endmacro %}
