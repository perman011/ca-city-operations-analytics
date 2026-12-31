select city_id, city_name, population, population_date
from {{ ref('cities') }}
