-- Los Angeles 311 in the shared columns: one row per request, newest version. The city has two
-- 311 systems, the old one and the one that began replacing it in March 2025.
with versions as (

    select
        casenumber, status, type, department_name, council_district, neighborhood_council,
        createddate, closeddate, systemmodstamp, latitude, longitude, source_dataset,
        _dlt_load_id
    from {{ source('bronze', 'los_angeles') }}

    union all by name

    -- The old system's columns, under the new one's names.
    select
        srnumber as casenumber, status, requesttype as type, owner as department_name,
        cd as council_district, ncname as neighborhood_council, createddate, closeddate,
        updateddate as systemmodstamp, latitude, longitude, source_dataset, _dlt_load_id
    from {{ source('bronze', 'los_angeles_old') }}

),

newest as (

    -- The two systems number their requests differently, so a number is one request.
    select *
    from versions
    qualify row_number() over (
        partition by casenumber
        order by systemmodstamp desc, _dlt_load_id desc
    ) = 1

),

requests as (

    select
        casenumber as service_request_id,
        source_dataset as source_system,
        -- Already Pacific time with no time zone.
        createddate as created_at,
        closeddate as closed_at,
        systemmodstamp as source_updated_at,
        -- The same moments with a zone, so a clock change doesn't add or remove an hour.
        createddate at time zone 'America/Los_Angeles' as created_instant,
        closeddate at time zone 'America/Los_Angeles' as closed_instant,
        status,
        -- la_departments.csv turns this into the one name. What follows it is left behind, because
        -- for a council office it is a councilmember's name.
        {{ la_department_spelling('department_name') }} as department_spelling,
        case when trim(type) <> '' then type end as complaint_type,
        -- Districts are 1 to 15, and the city sends 0 when it doesn't know. Anything that isn't
        -- a whole number in that range is left empty, not rounded into one.
        try_cast(council_district as double) as district_number,
        case
            when district_number between 1 and 15 and district_number = floor(district_number)
                then cast(district_number as integer)
        end as district,
        -- Neighborhood councils. The two systems spell them differently, and
        -- la_neighborhoods.csv gives each one name.
        trim(neighborhood_council) as neighborhood_spelling,
        -- A point needs both halves and has to be around the city, or it is left empty.
        latitude between 33.6 and 34.4 and longitude between -118.7 and -118.1 as has_point,
        case when has_point then cast(latitude as decimal(8, 3)) end as latitude,
        case when has_point then cast(longitude as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from newest

)

select
    'los_angeles' as city_id,
    r.source_system,
    r.service_request_id,
    r.created_at,
    cast(r.created_at as date) as created_date,
    r.closed_at,
    r.source_updated_at,
    r.status,
    -- A status missing from the map leaves this empty, which fails the build.
    m.outcome = 'open' as is_open,
    -- Empty for a spelling that isn't listed, so nothing typed by hand gets through.
    d.department as agency,
    r.complaint_type,
    r.district,
    coalesce(n.neighborhood, nullif(r.neighborhood_spelling, '')) as neighborhood,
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
    on m.city_id = 'los_angeles' and m.status = r.status
left join {{ ref('la_departments') }} as d
    on d.spelling = r.department_spelling
left join {{ ref('la_neighborhoods') }} as n
    on n.spelling = r.neighborhood_spelling
