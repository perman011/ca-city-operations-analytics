-- Warns when a city's newest request is more than 7 days old, as when its feed has stopped. Los
-- Angeles starts a new dataset each January, which has to be added to its loader by hand. A city
-- with no requests at all is listed too. Any row returned is a warning.
{{ config(severity='warn') }}

select c.city_id, max(r.created_date) as newest_created_date
from {{ ref('cities') }} as c
left join {{ ref('int_service_requests') }} as r
    on r.city_id = c.city_id
group by c.city_id
having coalesce(date_diff('day', max(r.created_date), {{ as_of_date() }}) > 7, true)
