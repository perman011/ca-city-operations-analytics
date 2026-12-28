# CA City Operations Analytics: project context

The guide for this project. Read it first, and update it whenever a decision changes.

Last updated: December 27, 2026

## Goal

Collect 311 service requests from several California cities, put them into one shared model, and show in Tableau how the cities compare.

This is an analytics engineering portfolio project, so the pipeline counts as much as the dashboard: a loader for each city, clean models in dbt, tests, and daily updates.

## Questions the dashboard should answer

1. Which city gets the most requests?
2. Which city resolves them fastest?
3. What are the most common problems in each city?
4. Which neighborhoods or districts have the most unresolved requests?
5. How do requests change over time?
6. Is weather related to the number of requests?
7. Which departments have the largest backlog?

## Decided

| Area | Decision |
|---|---|
| Getting the data | Python and dlt |
| Database | DuckDB, one local file |
| Transforming | dbt |
| Dashboard | Tableau, with charts and a map |
| Automation | GitHub Actions, once a day |
| History | Two years back from today, the same for every city |
| Map | Every open request, plus everything from the last 30 days |

## Proposed, not confirmed

These are working defaults. Move one up to "Decided" once it's agreed.

| Proposal | Why |
|---|---|
| Start with Los Angeles, San Francisco, Sacramento and Long Beach | All four publish their requests for free, with no key |
| Build San Francisco end to end first | It has one dataset and only two statuses |
| Add Orange County later, using Anaheim's code enforcement data | None of the ten Orange County cities we checked publishes full 311 data |
| Compare cities from April 1, 2025 | LA changed systems on March 28, 2025. Its monthly requests went from about 115,000 in February to about 208,000 in April, while the other three rose 4 to 25% |
| Leave out street addresses, and round lat/long to 3 decimals (about 100 m) | The dashboard is public, and an exact point can identify a home |
| Count duplicates as not open | Otherwise the same problem shows up twice |
| Pass the final tables to Tableau through Google Sheets | It's the only source Tableau Public refreshes by itself, once every 24 hours |
| Keep the raw files as GitHub release files | It's free, and each nightly run starts on an empty machine |
| Add Databricks later, on the same raw files and dbt models | It would show a cloud warehouse as well |
| Leave `agency` empty for Sacramento and Long Beach | Neither publishes a department, and a category isn't one |
| Measure response time only for finished requests, not cancelled or duplicate ones | Closing a duplicate in a minute says nothing about how fast a city works |
| Replace Long Beach's raw file on each load instead of keeping versions | It has no update column, so keeping every pull would store a full copy each night |
| Stay on dbt Core 1.12 for now | It's the version tested here with DuckDB. Version 2 is out and worth a look later |

## How the data flows

dlt calls each city's API and saves raw Parquet files. DuckDB loads those files and dbt builds the final tables. Google Sheets passes them to Tableau Public.

dbt has three layers: staging cleans one city at a time, intermediate puts the cities together, and marts holds the final tables.

## Tables

| Table | One row is | Used for |
|---|---|---|
| Raw files | One request, as of one pull | Keeping every version we've seen, except Long Beach (proposed) |
| `fct_service_request` | One request, newest version only | The base for the tables below |
| `fct_daily_city_operations` | One day, city, department and type | Charts over two years |
| `fct_request_map` | One spot and type, open or closed | The map |
| `fct_daily_weather` | One city and day | The weather question |

Lookup tables: `dim_city`, `dim_date`, `dim_agency`, `dim_complaint_type`, `dim_location`.

## Shared columns

Every city's staging model returns exactly these columns, so nothing above staging needs to know which city a row came from.

| Column | What it holds |
|---|---|
| `city_id` | `los_angeles`, `san_francisco`, `sacramento` or `long_beach` |
| `source_system` | The dataset the row came from, so LA's old and new systems stay apart |
| `service_request_id` | The city's request number |
| `created_at` | Pacific time, with no time zone |
| `created_date` | The Pacific day |
| `closed_at` | Pacific time, or empty |
| `source_updated_at` | When the city last changed the row, Pacific time, or empty |
| `status` | The city's own status |
| `is_open` | True when the status map says `open` |
| `agency` | The department, or empty if the city doesn't publish one (proposed) |
| `complaint_type` | The city's category |
| `district` | Council district number, or empty |
| `neighborhood` | Neighborhood name, or empty |
| `latitude`, `longitude` | Rounded to 3 decimals (proposed), or empty |
| `response_hours` | Hours from created to closed. Only when the status map says `closed` and the closed time isn't before the created time (proposed) |
| `ingested_at` | When we pulled the row, Pacific time |

The original plan's `description` column is left out because it's free text. Anything marked (proposed) is listed under "Proposed" and still needs a yes.

## Data sources

| City | Where | Column that shows changes | Times arrive in |
|---|---|---|---|
| Los Angeles | data.lacity.org: `2cy6-i7zn` (2026), `73a2-6ar5` (Mar 28 to Dec 2025) | `systemmodstamp` | Pacific, no time zone given |
| Los Angeles, old system | data.lacity.org: `h73f-gn57` (2025), `b7dx-7gc3` (2024) | `updateddate` | Pacific, no time zone given |
| San Francisco | data.sf.gov: `vw6y-z8j6` | `updated_datetime` | Pacific, no time zone given |
| Sacramento | ArcGIS: [SalesForce311_View](https://services5.arcgis.com/54falWtcpty3V47Z/arcgis/rest/services/SalesForce311_View/FeatureServer/0) | `DateUpdated` | UTC |
| Long Beach | data.longbeach.gov: `service-requests` | None, so reload the whole file | UTC |
| Weather | archive-api.open-meteo.com | Not needed, ask by date | Pacific, if you ask for it |

Long Beach's license (CC BY) requires credit on the dashboard.

## Open or closed

Decide from the status, never from a missing closed date. On December 27, 2026, Sacramento alone had 50,634 closed requests with no closed date.

| City | Open | Not open | Open on Dec 27, 2026 |
|---|---|---|---|
| Los Angeles | New, In Progress, Workorder Created, Inspection Required | Closed, Closed Ext-Referred, Cancelled, Reported, Potential Duplicate, Duplicate Confirm, Cannot Complete | 196,160 |
| Los Angeles, old system | Open, Pending, Forward | Closed, Cancelled, Referred Out | 11,428 |
| San Francisco | Open | Closed | 65,393 |
| Sacramento | NEW, IN PROGRESS | CLOSED, CANCELLED | 66,829 |
| Long Beach | New, In Progress | Closed, Closed Referred, Duplicate, Cancelled | 10,906 |

These are the statuses seen so far. A new one fails the build until it's added. The counts cover requests created in the last two years. The old-system count stops at March 31, 2025.

The list goes in `transform/seeds/status_map.csv` as `city_id, status, outcome`, where outcome is `open`, `closed` (finished work) or `other` (cancelled or duplicate).

## Rules

- Give each city its own loader and staging model. Cities come together only in the intermediate layer.
- Pull only the columns we need, and never names or free text.
- LA and San Francisco send Pacific times with no time zone. Tell dlt so with `"timezone": False`, or it saves them as UTC and they end up 7 or 8 hours off.
- Count days in Pacific time for every city.
- Test in every staging model that the request number is unique and never empty.
- Match our count to the city's own count for one full day before trusting a new model.
- Keep secrets and data files out of git.

## Next steps

1. San Francisco end to end: loader, dbt models, Google Sheet and a first Tableau view
2. Los Angeles, Sacramento and Long Beach
3. The nightly run on GitHub Actions
4. Weather
5. Databricks

## Still open

- Shared category names, so "graffiti" means the same thing in every city
- A population source, to compare requests per 1,000 people
- Whether the map should show LA's old-system requests that still say open, since that system was replaced in March 2025
- LA's "Reported" status, about 2,100 requests a week. They have a closed date, so they count as not open for now
- Sacramento's data terms, to read before the raw files or the dashboard go public
- Whether to count calls that only asked for information. On December 15, 2,080 of LA's 8,651 requests were "Information-Only". Sacramento has about 115,000 of type "Information" in two years
- Whether to count Sacramento's "Non City" requests, about 240,000 in two years
- Why about 9,900 Sacramento requests closed before they were created. They get no response time
- Which statuses besides Closed mean finished work, such as the "Referred" ones
- Sacramento has no status for duplicates, so some may count as finished work
- San Francisco's Closed includes duplicates (446 of 7,152 on November 2 to 4). Only a free-text note tells them apart
- Many San Francisco closed times in daylight saving time look an hour late. For requests created October 20 to 27, 3,337 of 16,282 closed ones closed almost exactly an hour after their last update, mostly MTA's. None did for November 9 to 16
- Tableau with a large Google Sheet, which is untested
- LA starts a new dataset each year, so look for the 2027 one in January
