select distinct
    {{ name_key('complaint_type') }} as complaint_type_key,
    city_id,
    complaint_type
from {{ ref('int_service_requests') }}
