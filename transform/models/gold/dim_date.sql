-- One row per day from the start of history to the day after today in California. A city further
-- east, such as Chicago, can already be on that next day, and no time zone is further ahead. The
-- range leaves out its end, hence + 2.
select
    cast(d.day as date) as date_day,
    year(d.day) as year,
    month(d.day) as month_number,
    monthname(d.day) as month_name,
    cast(date_trunc('month', d.day) as date) as month_start,
    isodow(d.day) as day_of_week_number,
    dayname(d.day) as day_name
from range({{ history_start() }}, {{ as_of_date() }} + 2, interval 1 day) as d (day)
