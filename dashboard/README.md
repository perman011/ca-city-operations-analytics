# Build the dashboard in Tableau Public

**This guide has not been built or tested in Tableau.** The table names, field names and numbers come from the database. Tableau's menu and button names are from memory and may differ in your version.

Anything you publish to Tableau Public is public, the data included. The tables hold no people's names or street addresses, and points are rounded to about 100 m.

The numbers below are from the build of December 29, 2026. Use them to check that each chart reads the data correctly. They change as new requests arrive. That day, request numbers, statuses and times matched the cities, except for 87 requests Sacramento has since removed and a few that changed or arrived after our pull.

## Before you start

1. Build the tables and send them to Google Sheets, as [publish/README.md](../publish/README.md) describes. You get one spreadsheet for each table:

| Spreadsheet | Table | One row is | Rows |
|---|---|---|---|
| Daily | `fct_daily_city_operations` | A day created, city, department and type | 214,557 |
| Map | `fct_request_map` | A spot, type and outcome: every open request, plus the last 30 days | 304,711 |
| Response times | `fct_response_times` | A city and type, for one month closed or the whole two years | 8,687 |
| Weather | `fct_daily_weather` | A city and day | 2,920 |

2. Install Tableau Public, which is free, and sign in.

## Connect

For each spreadsheet, add a data source: choose the Google Sheets or Google Drive connector, sign in to Google and pick the spreadsheet. Its first tab is the table.

Tableau guesses each field's type, so check these:

- **Dates** are stored as text. Set `date_day`, `date`, `month_start`, `first_created_date` and `last_created_date` to Date.
- **`district`** is a label, not an amount. Make it a dimension.
- **`latitude` and `longitude`** need the geographic roles Latitude and Longitude.
- **`outcome`** is `open`, `closed` (finished work) or `other`, which is neither, such as cancelled, duplicate, referred, or Los Angeles's "Reported" and "Cannot Complete". The daily table counts the three as `open_count`, `closed_count` and `other_count`.
- Empty cells mean the value is missing.

## One worksheet for each question

### 1. Which city gets the most requests?

- **Daily.** `city_name` on Rows, SUM(`request_count`) on Columns, sorted bars.
- Los Angeles 4,515,021, San Francisco 1,756,371, Sacramento 1,184,395, Long Beach 141,592.
- These aren't per person (each city's population is in `dim_city`, but none of the four sheets carries it), and Los Angeles's total includes calls that only asked for information.

### 2. Which city resolves them fastest?

- **Response times.** Filter `period` to `Two years` and `complaint_type` to `All types`. `city_name` on Rows, `median_response_hours` on Columns, sorted bars.
- That leaves one row for each city. Never add up or average medians from several rows.
- Median hours: San Francisco 12.46, Los Angeles 23.05, Sacramento 25.55, Long Beach 114.88.
- **Show the median, not the average.** A long tail of slow requests pulls the average far above it: 169.71 hours against 23.05 in Los Angeles.
- **Say on the chart that many requests close almost at once.** 28% of Los Angeles's timed requests and 23% of Sacramento's finish in under 5 minutes (San Francisco 2%, Long Beach 0.3%), which pulls those two medians down.
- In Los Angeles most of those are "Information-Only" calls: without them its median is 47 hours. These tables can't work out a median without them. For an average that leaves them out, use the daily table: SUM(`response_hours_total`) / SUM(`response_count`), with that type filtered out. It is 225.86 hours, against 169.71 with them.
- San Francisco often gives only the day a request closed, so some of its times come out short. Many of its closing times in daylight saving time look an hour late.
- For a trend, filter `period` to `Month`, keep the `All types` filter, and put `month_start` on Columns. A month here is the month a request was closed, and the first months hold only requests made since history starts.

### 3. What are the most common problems in each city?

- **Daily.** Filter `city_name` to one city at a time. `complaint_type` on Rows, SUM(`request_count`) on Columns, sorted, top 10.
- With a Top 10 filter, add the city filter to context, or the ten are picked across all cities.
- Categories are each city's own words, so don't compare them across cities. Sacramento has 326 and Long Beach 24.
- The top one in each: Los Angeles "Information-Only" (969,278), San Francisco "Street and Sidewalk Cleaning" (674,818), Sacramento "Solid Waste Scheduled Services" (116,275), Long Beach "Dumped Items" (56,518).

### 4. Which neighborhoods or districts have the most unresolved requests?

- **Map table.** Filter `outcome` to `open`. `city_name` and `district` on Rows, SUM(`request_count`) on Columns, sorted. Make a second sheet with `neighborhood` in place of `district`, one city at a time.
- Compare cities by district, not neighborhood: Long Beach publishes no neighborhoods. A district number only means something within its city, so keep `city_name` beside it.
- Label the blanks, don't hide them. Of Sacramento's 66,659 open requests, 28,924 have no district and 29,639 no neighborhood. For Los Angeles's 211,298 it's 8,684 and 19,347.
- Check what's inside a top bar. Los Angeles's top neighborhood, MacArthur Park (13,418 open, on the city's own labels), is mostly "Graffiti Removal" (11,470). Sacramento's, Parkway (12,115), has 11,695 at a single point, nearly all animal-control complaints.

### 5. How do requests change over time?

- **Daily.** `date_day` by month (continuous) on Columns, SUM(`request_count`) on Rows, `city_name` on Color.
- Compare cities from April 2025: Los Angeles changed systems on March 28, 2025.
- The first and latest months are partial. December 2024 has three days, and the newest day or two can still rise, since cities publish some requests late.
- Los Angeles's December 31, 2025 stops at 12:59, so that day looks low. The city's data has the same gap.
- `open_count` and `closed_count` count the requests made that day by how they stand now, not what happened that day.

### 6. Is weather related to the number of requests?

- **Weather.** Filter to one city. `date` (the exact day) on Columns, SUM(`request_count`) and `precipitation_mm` on Rows as a dual axis. Or a scatter plot: `temperature_max_c` or `precipitation_mm` on Columns, SUM(`request_count`) on Rows, `date` on Detail so each mark is one day.
- Color by the weekday of `date`. Weekends are much quieter (Los Angeles averages 3,177 requests on a Saturday and 8,034 on a Tuesday), and that can pass for a weather effect.
- There is one weather point for each city. The newest week of weather can still be revised, and the newest day or two of request counts can still rise. The table stops at yesterday, so take totals from the daily table. `request_count` is blank after a city's newest request, which means unknown, not zero.

### 7. Which departments have the largest backlog?

- **Daily.** `city_name` and `agency` on Rows, SUM(`open_count`) on Columns, sorted. For a top 10, filter to one city at a time, as in question 3. The map table filtered to `outcome` = `open` gives the same totals.
- Sacramento and Long Beach publish no department, so all of theirs is "Not published". Departments are each city's own.
- Los Angeles's backlog includes old-system requests that are still marked open. The largest: Los Angeles's OCB 77,619 and San Francisco's PW 43,864.

## The map

- **Map table.** `longitude` on Columns and `latitude` on Rows, both as dimensions, not sums. Mark type Circle, SUM(`request_count`) on Size, `outcome` on Color, and `complaint_type`, `agency` and `neighborhood` on Tooltip.
- It holds every open request, plus everything made in the last 30 days. So a request that isn't open shows only if it was made in those 30 days.
- Requests without a point aren't drawn: 28,532 of Sacramento's 66,659 open requests (43%) and 8,273 of Los Angeles's 211,298. Say so in the caption.
- **Watch for misleading hot spots.** The biggest spot on the map is in Sacramento (38.479, -121.432): 11,695 requests, all open, 11,589 of them "Animal Control Owned Animal Complaint". Next is a Los Angeles point (34.039, -118.260) with 3,848, 3,734 of them "Information-Only". Over two years that point has 81,935 requests, 78,679 "Information-Only", so it looks like a default address.
- Filter "Information-Only" out of the map, which deals with the Los Angeles spot, and explain the Sacramento one in the caption.
- Points are rounded to about 100 m, so many requests share a spot. The table is large, so start with one city selected.

## Filters and layout

- Show filters for `city_name`, `outcome` and `complaint_type`, and a date range.
- The four tables share `city_name`, so one city filter can drive them all: apply it to all worksheets that use related data sources.
- The date has a different name in each table: `date_day` (daily), `date` (weather), `month_start` (response times).
- Put the charts on one dashboard, and give the map its own.

## Refresh

When you publish, turn on the option that keeps the data in sync with Google Sheets. It may ask to keep your Google sign-in for this. Tableau Public then refreshes by itself once every 24 hours. The sheets only change when the publish script runs.

## Credits

Put these on the dashboard:

- **Long Beach:** "City of Long Beach Service Requests Submitted Through Go Long Beach APP", from the city's [open data](https://data.longbeach.gov/explore/assets/service-requests/), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Changed: two years only, points rounded, and counted.
- **Weather:** [Weather data by Open-Meteo.com](https://open-meteo.com/), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Changed: one point for each city, shown beside request counts. Keep the link next to the weather chart.
- **Los Angeles and San Francisco:** public domain (CC0 and PDDL), so no credit is asked. Naming them is still good manners.
- **Sacramento:** as far as we checked, no credit is asked. Read its data terms before you publish (see [CONTEXT.md](../CONTEXT.md)).

Open-Meteo's free API is for non-commercial use only, so the dashboard must carry no ads or subscriptions.
