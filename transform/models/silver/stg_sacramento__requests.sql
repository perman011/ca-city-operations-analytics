-- Sacramento 311 in the shared columns: one row per request, newest version.
with newest as (

    -- A request can close without date_updated moving. Two pulls then tie, and the later wins.
    select *
    from {{ source('bronze', 'sacramento') }}
    qualify row_number() over (
        partition by reference_number
        order by date_updated desc, _dlt_load_id desc
    ) = 1

),

requests as (

    select
        reference_number as service_request_id,
        -- The city sends moments with a zone. Shared times are Pacific with no time zone.
        date_created at time zone 'America/Los_Angeles' as created_at,
        date_closed at time zone 'America/Los_Angeles' as closed_at,
        date_updated at time zone 'America/Los_Angeles' as source_updated_at,
        -- The same moments as sent, so a clock change doesn't add or remove an hour.
        date_created as created_instant,
        date_closed as closed_instant,
        public_status as status,
        case when trim(category_name) <> '' then category_name end as complaint_type,
        -- "District 4" is district 4. The city has districts 1 to 8. "Non City" is left empty.
        try_cast(regexp_extract(council_district_number, '^District ([1-8])$', 1) as integer)
            as district,
        nullif(trim(neighborhood), '') as neighborhood,
        -- A point needs both halves and has to be around the county, or it is left empty.
        latitude between 38.2 and 38.9 and longitude between -121.9 and -121.0 as has_point,
        case when has_point then cast(latitude as decimal(8, 3)) end as latitude,
        case when has_point then cast(longitude as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from newest

)

select
    'sacramento' as city_id,
    'SalesForce311_View' as source_system,
    r.service_request_id,
    r.created_at,
    cast(r.created_at as date) as created_date,
    r.closed_at,
    r.source_updated_at,
    r.status,
    -- A status missing from the map leaves this empty, which fails the build.
    m.outcome = 'open' as is_open,
    -- The city publishes no department. The empty column still gets the other cities' type.
    cast(null as varchar) as agency,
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
    on m.city_id = 'sacramento' and m.status = r.status
