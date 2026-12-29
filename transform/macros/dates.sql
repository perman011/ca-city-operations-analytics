{# The day the numbers are for: today in California, unless a test passes var as_of. #}
{% macro as_of_date() -%}
    {%- set as_of = var('as_of', none) -%}
    {%- if as_of -%}
        cast('{{ as_of }}' as date)
    {%- else -%}
        cast(now() at time zone 'America/Los_Angeles' as date)
    {%- endif -%}
{%- endmacro %}

{# Every city keeps the same two years of history. #}
{% macro history_start() -%}
    cast({{ as_of_date() }} - interval 2 year as date)
{%- endmacro %}
