-- All cities together. Every lookup is added here, so gold only has to shape the data.
with requests as (

    -- Add each new city's model here with "union all by name".
    select * from {{ ref('stg_san_francisco__requests') }}
    union all by name
    select * from {{ ref('stg_long_beach__requests') }}
    union all by name
    select * from {{ ref('stg_sacramento__requests') }}
    union all by name
    select * from {{ ref('stg_los_angeles__requests') }}
    union all by name
    select * from {{ ref('stg_chicago__requests') }}
    union all by name
    select * from {{ ref('stg_new_york__requests') }}

)

select
    r.city_id || '-' || r.service_request_id as request_key,
    r.* exclude (agency, complaint_type),
    coalesce(r.agency, 'Not published') as agency,
    coalesce(r.complaint_type, 'Not published') as complaint_type,
    c.city_name,
    s.outcome
from requests as r
left join {{ ref('cities') }} as c
    on c.city_id = r.city_id
left join {{ ref('status_map') }} as s
    on s.city_id = r.city_id and s.status = r.status
where r.created_date >= {{ history_start() }}
