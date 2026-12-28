select
    created_date as date_day,
    city_id,
    city_name,
    agency,
    complaint_type,
    count(*) as request_count,
    count(*) filter (where outcome = 'open') as open_count,
    count(*) filter (where outcome = 'closed') as closed_count,
    count(*) filter (where outcome = 'other') as cancelled_or_duplicate_count,
    -- A total and a count, so an average can be worked out over any period.
    count(response_hours) as response_count,
    sum(response_hours) as response_hours_total
from {{ ref('int_service_requests') }}
group by all
