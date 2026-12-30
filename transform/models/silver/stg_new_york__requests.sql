-- New York 311 in the shared columns: one row per request, newest version, without the newest day.
with newest as (

    select *
    from {{ source('bronze', 'new_york') }}
    qualify row_number() over (
        partition by unique_key
        order by system_updated_at desc, _dlt_load_id desc
    ) = 1

),

complete_days as (

    -- The city publishes once a day, with requests up to about 2 a.m. of the day before. So the
    -- newest day in the data is only a stub, and is left out.
    select *
    from newest
    where cast(created_date as date) < (select cast(max(created_date) as date) from newest)

),

requests as (

    select
        unique_key as service_request_id,
        -- New York time with no time zone, as the city sends it, so days are New York's (proposed).
        created_date as created_at,
        closed_date as closed_at,
        system_updated_at at time zone 'America/New_York' as source_updated_at,
        -- The same moments with a zone, so a clock change doesn't add or remove an hour.
        created_date at time zone 'America/New_York' as created_instant,
        closed_date at time zone 'America/New_York' as closed_instant,
        status,
        nullif(trim(agency_name), '') as agency,
        -- The city writes 15 names two ways. Each pair gets one spelling: the mixed-case one,
        -- and the one with its apostrophe.
        case complaint_type
            when 'APPLIANCE' then 'Appliance'
            when 'ASBESTOS' then 'Asbestos'
            when 'Building Marshals office' then 'Building Marshal''s Office'
            when 'DOOR/WINDOW' then 'Door/Window'
            when 'ELECTRIC' then 'Electric'
            when 'ELEVATOR' then 'Elevator'
            when 'FLOORING/STAIRS' then 'Flooring/Stairs'
            when 'GENERAL' then 'General'
            when 'HEAT/HOT WATER' then 'Heat/Hot Water'
            when 'OUTSIDE BUILDING' then 'Outside Building'
            when 'PAINT/PLASTER' then 'Paint/Plaster'
            when 'PLUMBING' then 'Plumbing'
            when 'SAFETY' then 'Safety'
            when 'UNSANITARY CONDITION' then 'Unsanitary Condition'
            when 'WATER LEAK' then 'Water Leak'
            else nullif(trim(complaint_type), '')
        end as complaint_type,
        -- Council districts are 01 to 51. Anything else is left empty.
        try_cast(regexp_extract(council_district, '^(0?[1-9]|[1-4][0-9]|5[01])$', 1) as integer)
            as district,
        -- New York publishes no neighborhood, so this is the community board (proposed):
        -- "12 MANHATTAN" becomes "Manhattan 12", and "0 Unspecified" and "Unspecified BRONX" stay
        -- empty. The city's higher numbers, such as "64 MANHATTAN", are written the same way.
        case regexp_extract(community_board, '^[0-9]{2} (.+)$', 1)
            when 'BRONX' then 'Bronx'
            when 'BROOKLYN' then 'Brooklyn'
            when 'MANHATTAN' then 'Manhattan'
            when 'QUEENS' then 'Queens'
            when 'STATEN ISLAND' then 'Staten Island'
        end || ' ' || try_cast(left(community_board, 2) as integer) as neighborhood,
        -- A point needs both halves and has to be in the city, or it is left empty.
        latitude between 40.47 and 40.93 and longitude between -74.28 and -73.67 as has_point,
        case when has_point then cast(latitude as decimal(8, 3)) end as latitude,
        case when has_point then cast(longitude as decimal(8, 3)) end as longitude,
        to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles' as ingested_at
    from complete_days

)

select
    'new_york' as city_id,
    'erm2-nwe9' as source_system,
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
    on m.city_id = 'new_york' and m.status = r.status
