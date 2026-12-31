# Dashboard metrics (proposed)

The numbers the dashboard shows, and how each is worked out from the four published tables. These are
proposed, not agreed: see [CONTEXT.md](../CONTEXT.md). "Daily", "Response times", "Map" and "Weather"
are the four sheets listed in [README.md](README.md).

## Ready today

| Metric | How it's worked out | Sheet | Chart | Filters that work | Watch out |
|---|---|---|---|---|---|
| Requests | `SUM(request_count)` | Daily | Card, bars, line | City, type, department, day made | |
| Finished share | `SUM(closed_count) / SUM(request_count)` | Daily | Card | City, type, department, day made | Counted by the day made, so recent months read low: the four California cities together show 80% for December 2026 against about 90% before, and Long Beach fell from 75% for July to 35% for December. Cities record "finished" differently |
| Open now | `SUM(open_count)` | Daily | Card, table | City, type, department, day made | Today's status. Los Angeles includes 13,440 left in its old system |
| Open over 90 days | `SUM(open_count)` where `date_day` is more than 90 days before the newest | Daily | Card, table | City, type, department | |
| Typical time to finish | `median_response_hours`, with `period` = Two years and `complaint_type` = All types | Response times | Bars | City and type only, since medians can't be added up | Finished requests only, so read it beside the finished share. 28% of Los Angeles's timed requests and 23% of Sacramento's take under 5 minutes |
| Top request types | `SUM(request_count)` by `complaint_type`, as a share of the city's total | Daily | Cards, table | City, day made | Names don't compare across cities |
| Open by neighborhood | `SUM(request_count)` where `outcome` = open, by `neighborhood` (`district` for Long Beach) | Map | Map, list | City, type | 44% of Sacramento's open requests have no neighborhood, and 11,695 share one point |
| Change on a year ago | Requests April to November ÷ the same months a year before, minus 1 | Daily | Line | City, type | Los Angeles changed systems in March 2025 |
| Rainy-day difference | Average `request_count` on weekdays with 5 mm of rain or more ÷ on weekdays with none, minus 1, November to March | Weather | Bars | City | January 1, 2025 to December 23, 2026 only, without holidays. Los Angeles from April 2025. A pattern, not proof |
| Department backlog | `SUM(open_count)`, and its over-90-days part, by `agency` | Daily | Table | City, type | Only Los Angeles and San Francisco publish departments |

The page also shows how far the data goes: the newest `date_day` for each city.

**Information calls** are Los Angeles's "Information-Only" and Sacramento's "Other Information" and
"Homeless Camp General Information".

**Holidays left out of the rain figure** (the sketch types them in; a holiday column in the weather
table would be better): 2025-01-01, 01-20, 02-17, 11-11, 11-27, 11-28, 12-24, 12-25, 12-26, 12-31, and
2026-01-01, 01-19, 02-16, 11-11, 11-26, 11-27.

## KPI cards on the story page

The page draws these from the request table itself, so the four sheets can't feed them yet: Tableau would need a
new summary model. Every change names its own window. The windows end on the last settled day, one day before the
newest date in the data. **WoW** is the last 7 days against the 7 before, **MoM** the last 28 days against the 28
before, and **YoY** the last 28 days against the same days a year earlier (364 days back, so weekdays match). A
week with Christmas or Thanksgiving in it reads low.

| Card | How it's worked out | Watch out |
|---|---|---|
| New requests | Requests made in the last 28 days | |
| Finished | Requests closed as done in the last 28 days, by the day closed. Beside it, closed any way for every 100 new, except for Sacramento and Long Beach | About 1 in 20 finished Sacramento requests have no close date, and about half of Long Beach's cancelled and duplicate ones had none in December 2026, so their ratios would read low |
| Typical time to finish | Median hours of requests finished in the last 28 days, with and without information calls. Shown as up or down, not faster or slower | Only finished requests count, so a city that leaves old ones open can look faster. Data starts December 29, 2024, so the year-earlier figure can't include requests that took over about 11 months |
| Finished within 7 days | Among requests made in a window that ended 7 days earlier: finished within 168 hours, with and without information calls. Leaves out cancelled, referred, duplicate, and finished ones with no usable time | Dates differ from the other cards by 7 days |
| Open right now | Requests with status open, split by age | No change over time: the data holds only today's status |
| Biggest rise | The request type with the most extra requests against a year ago, a count and not a percent, among types with 200 or more in the window. Information calls and Sacramento's two review queues are left out | Type names are each city's own. A new type, such as San Francisco's "Information Reports" from October 22, 2026, raises that city's figures |

## Needs a new model or join

| Metric | Why it's worth it | What it takes |
|---|---|---|
| Finished within 7 days (suggested next) | A typical time counts only finished requests, so a city can look fast while leaving requests open. This counts the open ones too, among requests at least 7 days old | A count column in the daily table, from `response_hours` in silver. First decide how to treat finished requests with no usable time (about 60,000 in Sacramento, 4,600 in San Francisco) and cancelled, duplicate or referred ones (20% of Long Beach's) |
| Typical time without information calls | A median can't be worked out from other medians | A response times table without those types |
| What rain pushes up | Which types jump on rainy days | The daily and weather tables joined on city and day |
| Share still waiting, by time since asked | Speed that counts unfinished requests too. The story page draws it as a curve | A summary from the request table. Working rule, not agreed: only requests at least that old; leave out cancelled, referred and duplicate ones, and finished ones with no usable time |
| Requests by where they stand | The story page's dot field: finished within a day, a week, a month or longer, still open, or closed without work, by city and month | A summary from the request table |
| Requests by hour of the week | When people ask | Day-of-week and hour columns in a summary from the request table |

## Not possible yet

- **Requests per 1,000 residents in Tableau**: each city's population is in `dim_city`, but in none of the four
  sheets. Across cities it mostly shows what each city's 311 collects, not which city has more problems.
- **Backlog as a level over time**: the tables hold only today's status. The proposed change-history table would give
  it. Requests opened against closed each month can be worked out from the close dates, except for Sacramento, where
  about 1 in 20 finished requests have none.
- **One problem across cities**: each city names its own types.
