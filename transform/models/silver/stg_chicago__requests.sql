-- Chicago 311 in the shared columns: one row per request, newest version. Its times and days are
-- Chicago's own, not Pacific (proposed).
with newest as (

    select *
    from {{ source('bronze', 'chicago') }}
    qualify row_number() over (
        partition by sr_number
        order by last_modified_date desc, _dlt_load_id desc
    ) = 1

),

requests as (

    select
        sr_number as service_request_id,
        -- Already Chicago time with no time zone.
        created_date as created_at,
        closed_date as closed_at,
        last_modified_date as source_updated_at,
        -- The same moments with a zone, so a clock change doesn't add or remove an hour.
        created_date at time zone 'America/Chicago' as created_instant,
        closed_date at time zone 'America/Chicago' as closed_instant,
        -- The city marks a duplicate beside its status. Here it is a status of its own.
        case when "duplicate" then 'Duplicate' else status end as status,
        nullif(trim(owner_department), '') as agency,
        sr_type as complaint_type,
        -- These two are over half of all requests, and nearly all of each sit on one point, in one
        -- ward and community area, so no place is kept for them (proposed).
        coalesce(sr_type in ('311 INFORMATION ONLY CALL', 'Aircraft Noise Complaint'), false)
            as has_no_place,
        -- Wards are 1 to 50. Anything that isn't a whole number in that range is left empty.
        try_cast(ward as double) as ward_number,
        case
            when not has_no_place and ward_number between 1 and 50 and ward_number = floor(ward_number)
                then cast(ward_number as integer)
        end as district,
        -- chicago_community_areas.csv names these, 1 to 77. Any other number gets no name.
        case when not has_no_place then try_cast(community_area as integer) end as area_number,
        -- A point needs both halves and has to be in the city, or it is left empty.
        not has_no_place
            and latitude between 41.6 and 42.1 and longitude between -87.95 and -87.5 as has_point,
        case when has_point then cast(latitude as decimal(8, 3)) end as latitude,
        case when has_point then cast(longitude as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from newest

)

select
    'chicago' as city_id,
    'v6vf-nfxy' as source_system,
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
    a.community as neighborhood,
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
    on m.city_id = 'chicago' and m.status = r.status
left join {{ ref('chicago_community_areas') }} as a
    on a.area_numbe = r.area_number
