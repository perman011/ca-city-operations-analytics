-- Daily weather, one row per city and day. The loader replaces its file on every run, so there is
-- only one version of each day. Columns are taken by name, which leaves out dlt's own two.
select
    city_id,
    date,
    temperature_max_c,
    temperature_min_c,
    precipitation_mm
from {{ source('bronze', 'weather') }}
