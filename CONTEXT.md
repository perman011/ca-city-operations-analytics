# CA City Operations Analytics: project context

The guide for this project. Read it first, and update it whenever a decision changes.

Last updated: December 30, 2026

## Goal

Collect 311 service requests from several California cities, New York and Chicago, put them into one shared model, and show in Tableau how the cities compare.

The owner asked on December 30, 2026 to add New York and Chicago. More US cities, and cities abroad, are being looked at; nothing about them is decided.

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
| Layers | Medallion: bronze is the raw files, silver cleans, combines and does every lookup, gold holds tables ready to use |
| Dashboard | Tableau, with charts and a map |
| Automation | GitHub Actions, once a day |
| History | Two years back from today, the same for every city |
| Map | Every open request, plus everything from the last 30 days |

## Proposed, not confirmed

These are working defaults. Move one up to "Decided" once it's agreed.

| Proposal | Why |
|---|---|
| Start with Los Angeles, San Francisco, Sacramento and Long Beach | All four publish their requests for free, with no key. All four are built |
| Build San Francisco end to end first | It has one dataset and only two statuses. Done |
| Add Orange County later, using Anaheim's code enforcement data | None of the ten Orange County cities we checked publishes full 311 data |
| Compare cities from April 1, 2025 | LA changed systems on March 28, 2025. Its monthly requests went from about 115,000 in February to about 208,000 in April, while the other three rose 4 to 26%. LA's old system still took requests until November 3, 2025 |
| Leave out street addresses, and round lat/long to 3 decimals (about 100 m) | The dashboard is public, and an exact point can identify a home. The full loads already ran this way, so changing it means loading again |
| Count duplicates as not open | Otherwise the same problem shows up twice |
| Pass the final tables to Tableau through Google Sheets | It's the only source Tableau Public refreshes by itself, once every 24 hours. `publish/to_sheets.py` does it, and first ran against Google on December 29, 2026 |
| Keep the raw files as GitHub release files | It's free, and each nightly run starts on an empty machine. The nightly run uses the cache instead (next row) |
| Keep the raw files in the GitHub Actions cache between nightly runs | What the nightly run does, so no data file is attached to a release or a run. GitHub can drop a cache, and in a public repository pull requests from forks can read it |
| Add Databricks later, on the same raw files and dbt models | It would show a cloud warehouse as well |
| Leave `agency` empty for Sacramento and Long Beach | Neither publishes a department, and a category isn't one |
| Give each Los Angeles department one name from a seed list, count council offices as "Council office", and leave anything else empty | The city's department column holds a few people's names, and the rule is never names. The loader saves only a listed spelling, an empty value or `Unlisted`. A new department shows as "Not published" (a test warns past 100). Rows saved as `Unlisted` stay that way, and stay counted, after it's added, until LA is loaded again |
| Give each Los Angeles neighborhood council one name from a seed list | The two systems spell them differently, so one council would show twice. An unlisted spelling stays as sent, and a test warns |
| Leave a point empty when it falls outside a box around the city | A wrong point misplaces a dot on the map. Over two years, Sacramento's box drops 24 points and Los Angeles's 10,026, some of them just east of the city |
| Measure response time only for finished requests, not `other` ones such as cancelled, duplicate or referred | Closing a duplicate in a minute says nothing about how fast a city works |
| Count referred requests, and LA's "Reported" and "Cannot Complete", as `other` | Only clearly finished work counts toward response times. Long Beach alone has 26,141 "Closed Referred". Changing it is a seed edit |
| Ask Sacramento for rows changed or closed since the last run, with a day's overlap | A close doesn't always move the row's update time |
| Replace Long Beach's raw file on each load instead of keeping versions | It has no update column, so keeping every pull would store a full copy each night. A short or empty download fails the run, so the last copy stays |
| Replace the weather files on each load too | Each load asks for the whole range again, which picks up later revisions. The newest week seems to come from a faster model |
| Re-download Los Angeles, San Francisco and Sacramento in full once a week. Not built | Cities remove requests after we pull them, and these loaders only add rows |
| When no Los Angeles dataset covers the year, warn and carry on | Failing would stop the whole nightly run |
| Leave the weather table's request count empty after a city's newest request, and warn in the build when that request is more than 7 days old | A feed that stops would otherwise read as a city with no requests |
| Stay on dbt Core 1.12 for now | It's the version tested here with DuckDB. Version 2 is out and worth a look later |
| Gold is a small star (`fct_service_request` with date, city, department and type tables) plus four wide tables for Tableau | The wide tables need no joins, so each can go to a Google Sheet as it is. On December 29, 2026: daily 214,557 rows x 11 columns, map 304,711 x 12, response times 8,687 x 8, weather 2,920 x 7. The map is the largest, at 36.6% of the 10,000,000 cells a spreadsheet holds. The star shows the model |
| No location table. District and neighborhood stay on the fact table | The cities only share a district number |
| San Francisco's department is the text before " - " in its work queue | Over two years they group into 72 names. Some are outside companies, such as Recology and PGE, and DPH appears under more than one name |
| Count requests in the daily table by the day they were made. Closed means made that day and finished since | Its counts always add up. It has no average, median or backlog-over-time column: Tableau can divide total hours by their count, and medians are in `fct_response_times` |
| Name the dbt folders and database schemas `bronze`, `silver` and `gold` | The layers then show in the repo and in the database |
| Add a change-history table in silver (SCD 2), built from every version in bronze | It would show how a request's status changed over time. Not built yet |
| Measure the dashboard with the metrics in `dashboard/metrics.md`, and add "finished within 7 days" | A typical time counts only finished requests, so it can't show what's left undone. The new metric isn't built |
| Count each city's days and times in its own time zone | A day is then the city's own day. California stays Pacific, and so does `ingested_at`. The weather is asked for in the city's zone, up to its own yesterday |
| Give a request Chicago flags as a duplicate the status `Duplicate`, outcome `other` | The city marks a duplicate beside its status, and duplicates count as not open |
| Keep Chicago's information calls and aircraft noise complaints counted, with no point, ward or community area | Nearly all of each sit on one point. In November 2026 that was 43,508 of 45,454 calls and all 38,783 noise complaints |
| Use Chicago's community area, named from a seed list, as the neighborhood, and the ward as the district | The city sends the community area as a number |
| Use New York's community board as the neighborhood, written like `Manhattan 12`, keeping the codes for parks and airports, such as `Queens 83` (about 31,000 requests over two years) | New York publishes no neighborhood |
| Give each of the 15 New York categories written two ways one spelling: the mixed-case one, or the one with its apostrophe | Otherwise one category shows twice |
| Leave out the newest day in New York's data | The city publishes once a day, so that day holds about two hours |
| Save a new raw version of a New York request only when a value other than the city's row stamp changes | The city re-stamps rows that haven't changed |
| Keep the ZIP code and request channel in the raw files only, for Chicago and New York | They're kept for later work, and nothing above bronze reads them |
| End `dim_date` on the day after California's today | A city further east can already be on that day, and no time zone is further ahead. A California request dated tomorrow by mistake now passes its date test too |
| Take each city's population from the Census Bureau's estimate for July 1, 2025, typed into the `cities` seed | It's free and public, and counts the people inside the city limits. A newer estimate comes out each May |

## How the data flows

dlt calls each city's API, and Open-Meteo for the weather, and saves raw Parquet files. DuckDB loads those files and dbt builds the final tables. `publish/to_sheets.py` copies the wide tables to Google Sheets for Tableau Public to read.

dbt reads the Parquet files where they are (bronze) and builds two layers in DuckDB:

- **Silver:** one `stg_` model cleans each city (LA's two systems together) and one the weather. `int_service_requests` puts the cities together, keeps the last two years and adds city names and outcomes. `int_city_day_weather` puts the weather beside each day's request count.
- **Gold:** tables ready to use. Nothing here joins or reads raw files.

## Tables

| Table | One row is | Used for |
|---|---|---|
| Raw files (bronze) | One request, or one city and day of weather, as of one pull | Keeping every version we've seen, except Long Beach and weather, replaced on each load (proposed) |
| `stg_<city>__requests` (silver) | One city's request, newest version only | Cleaning |
| `stg_weather__daily` (silver) | One city and day | Cleaning |
| `int_service_requests` (silver) | One request from any city, last two years | Everything in gold |
| `int_city_day_weather` (silver) | One city and day with weather | Weather next to the request count, which is empty after the city's newest request (proposed) |
| `fct_service_request` (gold) | One request | The star's fact table |
| `fct_daily_city_operations` (gold) | One day created, city, department and type | Charts over two years |
| `fct_request_map` (gold) | One spot, type and outcome, with department, district and neighborhood | The map |
| `fct_response_times` (gold) | One city and type, for a month closed or the whole two years | Which city is fastest |
| `fct_daily_weather` (gold) | One city and day, up to the city's own yesterday | The weather question. The newest day or two can still rise, since cities publish some requests late. The count is empty after a city's newest request (proposed) |

Lookup tables: `dim_city` (with each city's population), `dim_date`, `dim_agency`, `dim_complaint_type`. Lookup lists (seeds, in `transform/seeds/`): `status_map`, `cities`, `la_departments`, `la_neighborhoods`, `chicago_community_areas`.

## Shared columns

Every city's staging model returns exactly these columns, so nothing above staging needs to know which city a row came from.

| Column | What it holds |
|---|---|
| `city_id` | `los_angeles`, `san_francisco`, `sacramento`, `long_beach`, `chicago` or `new_york` |
| `source_system` | The dataset the row came from, so LA's old and new systems stay apart |
| `service_request_id` | The city's request number |
| `created_at` | The city's own local time (California's is Pacific), with no time zone (proposed) |
| `created_date` | The day in that city (proposed) |
| `closed_at` | Local time, or empty |
| `source_updated_at` | When the city last changed the row, local time, or empty |
| `status` | The city's own status |
| `is_open` | True when the status map says `open` |
| `agency` | The department, or empty if the city doesn't publish one (proposed). LA's come from a seed list (proposed) |
| `complaint_type` | The city's category |
| `district` | Council district number (Chicago: the ward), or empty |
| `neighborhood` | Neighborhood name, or empty. LA's come from a seed list (proposed). Chicago's is the community area and New York's the community board (proposed) |
| `latitude`, `longitude` | Rounded to 3 decimals (proposed), or empty, also for points outside a box around the city (proposed) |
| `response_hours` | Hours from created to closed. Only when the status map says `closed` and the closed time isn't before the created time (proposed) |
| `ingested_at` | When we pulled the row, Pacific time |

`int_service_requests` adds `request_key`, `city_name` and `outcome`, and shows an empty department or type as `Not published`.

The original plan's `description` column is left out because it's free text. Anything marked (proposed) is listed under "Proposed" and still needs a yes.

## Data sources

Each source has its own loader in `ingestion/`.

| City | Where | Column that shows changes | Times arrive in |
|---|---|---|---|
| Los Angeles | data.lacity.org: `2cy6-i7zn` (2026), `73a2-6ar5` (Mar 28 to Dec 2025) | `systemmodstamp` | Pacific, no time zone given |
| Los Angeles, old system | data.lacity.org: `h73f-gn57` (2025), `b7dx-7gc3` (2024) | `updateddate` | Pacific, no time zone given |
| San Francisco | data.sf.gov: `vw6y-z8j6` | `updated_datetime` | Pacific, no time zone given |
| Sacramento | ArcGIS: [SalesForce311_View](https://services5.arcgis.com/54falWtcpty3V47Z/arcgis/rest/services/SalesForce311_View/FeatureServer/0) | `DateUpdated`, but a close doesn't always move it, so `DateClosed` too | UTC |
| Long Beach | data.longbeach.gov: `service-requests` | None, so reload the whole file | UTC |
| Chicago | data.cityofchicago.org: `v6vf-nfxy` | `last_modified_date` | Chicago time, no time zone given |
| New York | data.cityofnewyork.us: `erm2-nwe9` | `:updated_at` | Eastern, no time zone given. `:updated_at` is UTC |
| Weather | archive-api.open-meteo.com, one point per city | Not needed, ask by date | The city's own time zone, if you ask for it |
| Population | census.gov/quickfacts, typed into the `cities` seed by hand | Not loaded. A newer estimate comes out each May | Not needed |

Los Angeles serves two copies of its data that can be a version apart. Before trusting a count, check the reply's `X-SODA2-Data-Out-Of-Date` header.

Licences: Los Angeles is CC0 and San Francisco PDDL, both public domain. Long Beach (CC BY 4.0) and Open-Meteo (CC BY 4.0, free API for non-commercial use only) need credit on the dashboard: the lines are in `dashboard/README.md`. Census population figures are US government work, free to use. Sacramento has its own terms (see "Still open"). Chicago's terms are unread, and New York's aren't formally confirmed (both under "Still open").

## Open or closed

Decide from the status, never from a missing closed date. On December 29, 2026, Sacramento alone had 50,601 closed requests with no closed date.

| City | Open | Not open | Open on Dec 29, 2026 |
|---|---|---|---|
| Los Angeles | New, In Progress, Workorder Created, Inspection Required | Closed, Closed Ext-Referred, Cancelled, Reported, Potential Duplicate, Duplicate Confirm, Cannot Complete | 197,858 |
| Los Angeles, old system | Open, Pending, Forward | Closed, Cancelled, Referred Out | 13,440 |
| San Francisco | Open | Closed | 65,464 |
| Sacramento | NEW, IN PROGRESS | CLOSED, Closed, CANCELLED | 66,659 |
| Long Beach | New, In Progress | Closed, Closed Referred, Duplicate, Cancelled | 11,012 |
| Chicago | Open | Completed, Canceled, Duplicate | 109,636 (Dec 30) |
| New York | Open, In Progress, Assigned, Pending, Started | Closed, Unspecified | 290,031 (Dec 30) |

`Duplicate` isn't one of Chicago's statuses: it's what the staging model gives a request the city flags as a duplicate (proposed). On December 30, Chicago's and New York's APIs showed no other statuses in two years.

These are the statuses seen so far. A new one fails the build until it's added. The counts cover requests created in the two years to December 29, 2026. Chicago's and New York's cover requests made December 30, 2024 to December 28, 2026, and matched each city's API. Sacramento writes `CLOSED` and, on 76 requests, `Closed`. Of the old system's open requests, 2,080 were made after March 31, 2025, when the new system had started.

The list goes in `transform/seeds/status_map.csv` as `city_id, status, outcome`, where outcome is `open`, `closed` (finished work) or `other` (neither, such as cancelled, duplicate or referred). After editing a seed, build once with `dbt --no-partial-parse build`, or a unit test can still see the old rows. A seed that gained or lost a column also needs `--full-refresh` once on a database built before, or it fails to load.

## Rules

- Give each city its own loader and staging model. Cities come together only in `int_service_requests`.
- Do joins and lookups in silver. Gold only shapes what silver gives it.
- Pull only the columns we need, and never names or free text.
- LA, San Francisco, Chicago and New York send local times with no time zone. Tell dlt so with `"timezone": False`, or it saves them as UTC and they end up hours off.
- Count days in each city's own time zone: Pacific for California, Chicago time and New York time (proposed).
- Test in every staging model that the request number is unique and never empty.
- Match our count to the city's own count for one full day before trusting a new model.
- Keep secrets and data files out of git.

## Next steps

The loaders, the dbt models and the publish script are written, `data/city_ops.duckdb` holds all six cities over two years with every check passing, and the Google Sheets are set up and filled with all six cities. The nightly run was set up on December 29, 2026, and has loaded all six since December 30: that run took 48 minutes, New York's and Chicago's first full loads included. Left:

1. Update the `add-city` skill: it still says every city's times and days are Pacific, and needs the time zone rule
2. Add LA's 2027 dataset in early January. The city starts a new one, and new requests are missed until it's added
3. Build the Tableau dashboard (`dashboard/README.md`). On hold since December 29, 2026. A design for it, an interactive data-story page kept as a private Claude artifact, is waiting for a decision: use that page as the dashboard, or build Tableau to look like it. Its source isn't in the repository yet
4. Later: the change-history table and Databricks

## Still open

- Shared category names, so "graffiti" means the same thing in every city
- How to compare cities per resident. Requests per 1,000 residents mostly shows what each city's 311 collects: Long Beach's covers 24 kinds of request, about 30% of Chicago's requests other than information calls are aircraft noise, and Sacramento's includes some matters that aren't the city's
- Whether the map should show LA's old-system requests that still say open (13,440), since that system was replaced in March 2025
- Whether to drop the few LA requests that are in both systems. The old one took 53,234 after March 31, 2025, and matching by place and time suggests only about 20 to 116 of them are in the new one too (1,933 have no point and couldn't be tested)
- LA's December 31, 2025 is half a day: its 2025 dataset stops at 12:59, and the city's data has the gap too (3,361 requests, against 8,149 the day before)
- LA's "Reported" status, about 2,000 requests a week. They have a closed date, so they count as not open for now
- Sacramento's data terms, still unread. The nightly run keeps its raw rows in the GitHub Actions cache already, and they're to be read before the dashboard goes public. A first check found that a dashboard is a derivative work under them, no credit is asked, republishing raw rows is unclear, and whoever uses the data agrees to indemnify the city
- Whether to count calls that only asked for information. On December 15, 2,080 of LA's 8,651 requests were "Information-Only". Sacramento has about 115,000 of type "Other Information" in two years
- LA finished 1,106,983 of its 3,899,071 timed requests (28%) in under 5 minutes, 969,277 of them "Information-Only". Sacramento is at 23%, San Francisco 2%, Long Beach 0.3%. LA's median response is 23 hours with the information calls and 47 without. No rule was changed for this
- Whether to count Sacramento's "Non City" requests, about 240,000 in two years
- Why about 9,900 Sacramento requests closed before they were created. They get no response time
- Which statuses besides Closed mean finished work, such as the "Referred" ones
- Sacramento has no status for duplicates, so some may count as finished work
- San Francisco's Closed includes duplicates (446 of 7,152 on November 2 to 4). Only a free-text note tells them apart
- San Francisco often gives only the day a request was closed: 22,284 closed requests over two years, nearly all PW. Counted from midnight, their response hours come out short, and the 973 made that same day get none. Count to the last update when it's on that day, or leave their hours empty?
- 3,425 requests sit in San Francisco's `Duplicate Case Hold` queue, the last made March 18, 2025, and 270 still say Open. They show as a department and count as open or finished work. Should they count as `other`?
- 4,604 San Francisco requests closed before they were made over two years, 977 of them with only a date. They get no response time
- Many San Francisco closed times in daylight saving time look an hour late. For requests created October 20 to 27, 3,337 of 16,282 closed ones closed almost exactly an hour after their last update, mostly MTA's. None did for November 9 to 16
- In the map table, 83,927 of Los Angeles's 110,181 open rows with a point stand for a single request, with its type and day, to about 100 m. Decide whether that's coarse enough before the map goes public
- Cities remove requests after we pull them, and our tables keep them with their last status. On December 29 Sacramento had removed 87, all made December 24. The other three cities had removed none, but our first pull was December 28, so that covers under a day
- To fetch everything again, use a new `--pipeline` name. A new state folder alone isn't enough: dlt reads its bookmark back from the raw folder. To drop removed requests, use a new raw folder too
- 11,695 of Sacramento's open requests sit on one map point (38.479, -121.432, in Parkway), 11,589 of them "Animal Control Owned Animal Complaint". Find out why, since they drive its neighborhood and map figures
- One New York map point in Bronx 12 made 27,906 home-noise complaints from December 2 to 29, 2025, and 5 from December 1 to 28, 2026 (matches the city's API). It's large enough to turn New York's year-on-year changes. The cause isn't known, and the counts are left as the city sends them
- When restoring raw files, bring back each city's whole folder, not only `requests/`. With the state folder gone too, the load fails without the rest (seen with Sacramento)
- A change a city publishes more than a day late, or a Sacramento change that moves neither date, is missed until a full re-read
- LA raw files made before the loader began cutting departments down still hold people's names. They must be loaded again before any of them is cached or published. The loader only adds files, and dlt keeps its bookmark in both folders, so first delete `data/raw/los_angeles` and `data/state/los_angeles`, or move them out of `data/raw` and `data/state` altogether: the nightly run caches both folders whole. Sample files under `data/trial/raw/los_angeles` from before the change hold them too
- Guesses in `la_departments.csv` to confirm: `EV` (463 requests) is kept as an unknown code, `PMZ` and district offices count as LADOT, County Storm Drain as LACFCD, and recycLA stays apart from LASAN
- From November 2027 a fresh load finds no LA old-system requests, saves no folder for them, and the build fails
- The nightly run: if one loader fails, that night's loads aren't saved and nothing is built or published. A run that finds no saved files loads two years again: the first, on December 29, took 34 of its 350 minutes. GitHub turns off the schedule of a public repository after 60 days without activity; turn it back on from the Actions tab. GitHub can also start it late: the first scheduled run, on December 30, began about 7 hours after 11:17 UTC
- The publish script: dates arrive in the sheets as text. A sign-in error from Google isn't retried, and a spreadsheet shared as Viewer only fails at its first write. Each sheet is cleared and then refilled, so a run that fails part way leaves one cut short until the next good run
- A load that fails while writing leaves Long Beach or the weather with no raw file until the next good run
- If a city writes districts a new way, the column just goes empty: no test catches it
- Tableau with a large Google Sheet, which is untested (the map table has 304,711 rows, and 666,287 with all six cities)
- LA starts a new dataset each year, so add the 2027 one in January. Until then the loader warns and misses 2027 requests, the weather table leaves those days' counts empty, and after 7 days the build warns
- With all six cities the Google Sheets map table is 666,287 rows x 12 columns (the run of December 30, 2026), 80% of the 10,000,000 cells a spreadsheet holds, so it fits for now. A busy season could take it further: an estimate from June 2026's volumes is about 92%, before any growth in California. One table that is too big stops the run before any sheet is sent, so all four would stop updating. To propose: send the tables that fit, and warn at 85%
- The Chicago and New York loaders stop at the first short reply. If a city ever capped replies below 50,000 rows, a load would end early with no error. Stopping only at an empty reply would cost one more request
- A first load started late in the evening Pacific time (after 9 p.m. for New York, 10 p.m. for Chicago) misses the oldest day of the two years, because the loader counts from the city's date and the build from California's. That day drops out of the two years the next day
- Chicago's newest day holds only a few hours, while New York's is left out, so a daily chart of Chicago ends in a false drop
- Chicago's typical time to finish will read near zero: information calls and aircraft noise complaints are about 58% of its finished requests, many closed the second they were made
- Chicago's data terms are unread: the page refused the request
- New York's FAQ says there are no restrictions on its data. That isn't formally confirmed
- About 3% of New York's closed dates are a date only. The Department of Buildings never sends a real closing time: all 204,367 of its closed requests over two years are closed at midnight or at the moment they were made, so their response hours are zero or up to a day short. To propose: give them no response time. Decide before New York's response times are shown
- New York's autumn clock change: 72 requests over two years, made in the hour that repeats, look closed before they were made and get no response time
- About 59,000 Chicago information calls sit on points of their own and lose them with the rest (about 1,260,000 share one point). Keeping them would mean blanking by type and point together
- 25,764 open New York requests carry a closing time, most of them Buildings'. The status decides, so they count as open and get no response time, but `closed_at` still reaches the fact table. Empty it for open requests?
- New York publishes no information-only calls, so its counts don't compare directly with those of cities that do
- New York's `Unspecified` status counts as `other` (312 requests in the two years to December 30). What it means isn't known
