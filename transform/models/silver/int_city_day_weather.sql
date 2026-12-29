-- Weather next to the number of requests, one row per city and day. The rows come from the
-- weather, so a day with no requests stays, counted as 0. After a city's newest request the count
-- is left empty: its feed may have stopped, which isn't the same as no requests.
with requests as (

    select city_id, created_date as date, count(*) as request_count
    from {{ ref('int_service_requests') }}
    group by all

),

newest as (

    select city_id, max(date) as newest_date
    from requests
    group by city_id

)

select
    w.city_id,
    w.date,
    w.temperature_max_c,
    w.temperature_min_c,
    w.precipitation_mm,
    c.city_name,
    case when w.date <= n.newest_date then coalesce(r.request_count, 0) end as request_count
from {{ ref('stg_weather__daily') }} as w
left join {{ ref('cities') }} as c
    on c.city_id = w.city_id
left join newest as n
    on n.city_id = w.city_id
left join requests as r
    on r.city_id = w.city_id and r.date = w.date
where w.date >= {{ history_start() }}
