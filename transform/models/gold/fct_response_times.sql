with finished as (

    select
        city_id,
        city_name,
        complaint_type,
        cast(date_trunc('month', closed_at) as date) as closed_month,
        response_hours,
        cast(response_hours as double) as hours
    from {{ ref('int_service_requests') }}
    where response_hours is not null

)

select
    city_id,
    city_name,
    case when grouping(complaint_type) = 1 then 'All types' else complaint_type end as complaint_type,
    case when grouping(closed_month) = 1 then 'Two years' else 'Month' end as period,
    closed_month as month_start,
    count(*) as finished_count,
    -- An exact total, so every build rounds a tie the same way (avg over doubles didn't).
    cast(sum(response_hours) / count(*) as decimal(12, 2)) as average_response_hours,
    cast(median(hours) as decimal(12, 2)) as median_response_hours
from finished
group by grouping sets (
    (city_id, city_name, complaint_type, closed_month),
    (city_id, city_name, complaint_type),
    (city_id, city_name, closed_month),
    (city_id, city_name)
)
