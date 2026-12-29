select
    city_id,
    city_name,
    latitude,
    longitude,
    complaint_type,
    agency,
    district,
    neighborhood,
    outcome,
    count(*) as request_count,
    min(created_date) as first_created_date,
    max(created_date) as last_created_date
from {{ ref('int_service_requests') }}
where is_open or created_date >= {{ as_of_date() }} - 30
group by all
