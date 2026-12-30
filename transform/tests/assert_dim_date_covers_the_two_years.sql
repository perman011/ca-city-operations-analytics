-- One row for every day from the start of history to the day after today in California, with no
-- gaps. A city further east can already be on that next day.
select count(*) as days, min(date_day) as first_day, max(date_day) as last_day
from {{ ref('dim_date') }}
having count(*) != date_diff('day', {{ history_start() }}, {{ as_of_date() }}) + 2
    or min(date_day) is distinct from {{ history_start() }}
    or max(date_day) is distinct from {{ as_of_date() }} + 1
