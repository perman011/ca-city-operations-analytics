select
    cast(d.day as date) as date_day,
    year(d.day) as year,
    month(d.day) as month_number,
    monthname(d.day) as month_name,
    cast(date_trunc('month', d.day) as date) as month_start,
    isodow(d.day) as day_of_week_number,
    dayname(d.day) as day_name
from range({{ history_start() }}, {{ as_of_date() }} + 1, interval 1 day) as d (day)
