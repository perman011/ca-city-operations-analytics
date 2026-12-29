-- Warns when a Los Angeles request has a neighborhood that isn't one of the names in
-- la_neighborhoods.csv. The city has then written a neighborhood council a way that isn't listed.
-- It goes through as sent, so that council can show up twice. Add the spelling to the seed.
{{ config(severity='warn') }}

select service_request_id, neighborhood
from {{ ref('stg_los_angeles__requests') }}
where neighborhood not in (select neighborhood from {{ ref('la_neighborhoods') }})
