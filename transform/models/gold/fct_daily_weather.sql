select
    city_id,
    date,
    temperature_max_c,
    temperature_min_c,
    precipitation_mm,
    city_name,
    request_count
from {{ ref('int_city_day_weather') }}
