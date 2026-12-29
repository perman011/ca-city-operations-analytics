-- Long Beach 311 in the shared columns: one row per request, newest load.
with newest as (

    -- The city publishes no update time, so the newest pull wins.
    select *
    from {{ source('bronze', 'long_beach') }}
    qualify row_number() over (
        partition by casenumber
        order by _dlt_load_id desc
    ) = 1

),

requests as (

    select
        casenumber as service_request_id,
        -- The city sends moments with a zone. Shared times are Pacific with no time zone.
        createddate at time zone 'America/Los_Angeles' as created_at,
        closeddate at time zone 'America/Los_Angeles' as closed_at,
        -- The same moments as sent, so a clock change doesn't add or remove an hour.
        createddate as created_instant,
        closeddate as closed_instant,
        status,
        type as complaint_type,
        -- "CD 7" is district 7. The city has districts 1 to 9.
        try_cast(regexp_extract(citydistrict_c, '^CD ([1-9])$', 1) as integer) as district,
        -- A point needs both halves and has to be around the city, or it is left empty.
        latitude between 33.7 and 33.9 and longitude between -118.3 and -118.0 as has_point,
        case when has_point then cast(latitude as decimal(8, 3)) end as latitude,
        case when has_point then cast(longitude as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from newest

)

select
    'long_beach' as city_id,
    'service-requests' as source_system,
    r.service_request_id,
    r.created_at,
    cast(r.created_at as date) as created_date,
    r.closed_at,
    -- Empty columns still get a type, so the table matches the other cities'.
    cast(null as timestamp) as source_updated_at,
    r.status,
    -- A status missing from the map leaves this empty, which fails the build.
    m.outcome = 'open' as is_open,
    cast(null as varchar) as agency,
    r.complaint_type,
    r.district,
    cast(null as varchar) as neighborhood,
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
    on m.city_id = 'long_beach' and m.status = r.status
