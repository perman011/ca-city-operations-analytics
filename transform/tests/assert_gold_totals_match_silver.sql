-- Nothing is lost or counted twice between silver and gold. Any row returned is a failure.
with silver as (
    select count(*) as requests, count(*) filter (where is_open) as open_requests
    from {{ ref('int_service_requests') }}
),

gold as (
    select
        (select count(*) from {{ ref('fct_service_request') }}) as fact_requests,
        (select sum(request_count) from {{ ref('fct_daily_city_operations') }}) as daily_requests,
        (select sum(open_count + closed_count + cancelled_or_duplicate_count)
         from {{ ref('fct_daily_city_operations') }}) as daily_split,
        (select sum(open_count) from {{ ref('fct_daily_city_operations') }}) as daily_open,
        (select sum(request_count) from {{ ref('fct_request_map') }} where outcome = 'open') as map_open
)

select *
from silver, gold
where fact_requests is distinct from requests
   or daily_requests is distinct from requests
   or daily_split is distinct from requests
   or daily_open is distinct from open_requests
   or map_open is distinct from open_requests
