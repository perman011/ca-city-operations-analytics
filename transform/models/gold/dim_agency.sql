select distinct
    {{ name_key('agency') }} as agency_key,
    city_id,
    agency
from {{ ref('int_service_requests') }}
