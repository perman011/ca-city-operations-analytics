-- San Francisco 311 in the shared columns: one row per request, newest version.
with newest as (

    select *
    from {{ source('bronze', 'san_francisco') }}
    qualify row_number() over (
        partition by service_request_id
        order by updated_datetime desc, _dlt_load_id desc
    ) = 1

),

requests as (

    select
        service_request_id,
        -- Already Pacific time with no time zone.
        requested_datetime as created_at,
        closed_date as closed_at,
        updated_datetime as source_updated_at,
        -- The same moments with a zone, so a clock change doesn't add or remove an hour.
        requested_datetime at time zone 'America/Los_Angeles' as created_instant,
        closed_date at time zone 'America/Los_Angeles' as closed_instant,
        status_description as status,
        -- The city publishes work queues ("Recology - Abandoned"). The department is the first part,
        -- after removing the marker it puts on retired queues.
        nullif(split_part(
            regexp_replace(agency_responsible, '^\{DEPRECATED - DO NOT USE\}\s*', ''), ' - ', 1
        ), '') as agency,
        service_name as complaint_type,
        -- Districts are 1 to 11. The city sends 0 when it doesn't know.
        nullif(try_cast(try_cast(supervisor_district as double) as integer), 0) as district,
        analysis_neighborhood as neighborhood,
        -- A point needs both halves and has to be in the city, or it is left empty.
        lat between 37.6 and 37.9 and "long" between -123.1 and -122.3 as has_point,
        case when has_point then cast(lat as decimal(8, 3)) end as latitude,
        case when has_point then cast("long" as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from newest

)

select
    'san_francisco' as city_id,
    'vw6y-z8j6' as source_system,
    r.service_request_id,
    r.created_at,
    cast(r.created_at as date) as created_date,
    r.closed_at,
    r.source_updated_at,
    r.status,
    -- A status missing from the map leaves this empty, which fails the build.
    m.outcome = 'open' as is_open,
    r.agency,
    r.complaint_type,
    r.district,
    r.neighborhood,
    r.latitude,
    r.longitude,
    cast(
        case
            when m.outcome = 'closed' and r.closed_instant >= r.created_instant
                then (epoch(r.closed_instant) - epoch(r.created_instant)) / 3600.0
        end as decimal(12, 2)
    ) as response_hours,
    r.ingested_at
from requests as r
left join {{ ref('status_map') }} as m
    on m.city_id = 'san_francisco' and m.status = r.status
