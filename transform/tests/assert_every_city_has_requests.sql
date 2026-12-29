-- Every city has requests on at least one day with weather. A city left out of
-- int_service_requests still gets its weather days, all with an empty request count, and a city
-- with no weather gets no days at all. Any row returned is a failure.
select c.city_id
from {{ ref('cities') }} as c
where not exists (
    select 1
    from {{ ref('int_city_day_weather') }} as w
    where w.city_id = c.city_id and w.request_count > 0
)
