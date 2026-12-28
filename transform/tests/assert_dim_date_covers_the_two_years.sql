-- One row for every day from the start of history to today, with no gaps.
select count(*) as days, min(date_day) as first_day, max(date_day) as last_day
from {{ ref('dim_date') }}
having count(*) != date_diff('day', {{ history_start() }}, {{ as_of_date() }}) + 1
    or min(date_day) is distinct from {{ history_start() }}
    or max(date_day) is distinct from {{ as_of_date() }}
