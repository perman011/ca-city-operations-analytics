---
name: add-city
description: Use when adding a city to this project's pipeline, or when writing or changing a city's dlt loader, staging model, status list or tests.
---

# Add a city

Every city ends up with the same columns, listed under "Shared columns" in CONTEXT.md. Match them exactly, so nothing above staging has to change. `docs/sources/column_mapping.md` shows which city column feeds each one.

If the city isn't in the Data sources table in CONTEXT.md, run the `source-scout` agent on it first, and stop if it doesn't fit.

## Files

| File | What goes in it |
|---|---|
| `ingestion/<city_id>.py` | The dlt loader |
| `ingestion/tests/test_<city_id>.py` | Tests for the loader's own logic, with no network |
| `transform/models/bronze/_sources.yml` | The city, added as a `bronze` table |
| `transform/models/silver/stg_<city_id>__requests.sql` | One row per request, shared columns only |
| `transform/models/silver/stg_<city_id>__requests.yml` | Tests |
| `transform/seeds/status_map.csv` | The city's statuses: `city_id,status,outcome` |
| `transform/seeds/cities.csv` | The city's name and population: `city_id,city_name,population,population_date` (the Census Bureau's estimate for the city) |
| `transform/models/silver/int_service_requests.sql` | The city, added with `union all by name` |
| `transform/models/silver/int_service_requests.yml` | An empty input for the new model in each unit test, or they fail |
| `ingestion/weather.py` | The city's point, in `POINTS`. A city with no weather fails the build |
| `.github/workflows/nightly.yml` | A step that runs the new loader. A safety hook lets only a person change this file |

`ingestion/san_francisco.py` and `stg_san_francisco__requests` are the ones to copy. Gold doesn't change.

`outcome` is `open`, `closed` (finished work) or `other` (neither, such as cancelled, duplicate or referred). If you can't tell which a status is, list it under "Still open" in CONTEXT.md.

## Loader

- Save Parquet to `data/raw/<city_id>/requests/`, and keep dlt's state in `data/state/`. Append each pull. Long Beach has no update column, so load all of it and replace the last copy (`write_disposition="replace"`).
- Run it from the project root, so dlt reads `.dlt/config.toml`.
- Turn times into datetimes before handing rows to dlt, or it can't compare them with its bookmark.
- Page from the last row read, not by offset, so a row that changes mid-load doesn't push another one out.
- Try it under its own `--pipeline`, `--raw-dir` and `--state-dir`, so the real bookmark isn't touched.
- Test a first load and a later one against a stand-in for the city, as `ingestion/tests/test_san_francisco.py` does. Both San Francisco loader bugs only showed on a later load.
- Raw files leave this computer: the nightly run keeps them in the GitHub Actions cache. So leave out names, free text and addresses, and round lat/long, here. Rounding and dropping addresses are still proposed in CONTEXT.md. Rounding can't be undone without loading again, so confirm both before the first real load.
- LA and San Francisco: give each time column its own setting. One dict shared by several columns only reaches one of them.

```python
times = {c: {"data_type": "timestamp", "timezone": False}
         for c in ("requested_datetime", "updated_datetime", "closed_date")}
```

- Sacramento (ArcGIS) reports errors with HTTP 200 and sends at most 2,000 rows a call. Check the reply for `error`, and page by `OBJECTID`.
- Ask Sacramento for `outSR=4326`. Without it, points arrive in metres, and rounding them to 3 decimals hides nothing.

## Staging

- Staging models are tables, set in `dbt_project.yml`. A view would store the Parquet path and only work from inside `transform/`.
- Read the raw files with `{{ source('bronze', '<city_id>') }}`, so a unit test can swap in its own rows.
- Write that unit test first, and watch it fail.
- `ingested_at` comes from dlt: `to_timestamp(cast(_dlt_load_id as double)) at time zone 'America/Los_Angeles'`.
- `service_request_id` is text, `district` a whole number, `created_date` a date, the times are timestamps, and `response_hours`, `latitude` and `longitude` are decimals. Each city writes districts differently: see the column mapping.
- Keep the newest version of each request:

```sql
qualify row_number() over (
    partition by <request number> order by <updated time> desc, _dlt_load_id desc) = 1
```

- Times leave staging as Pacific time with no time zone. LA and San Francisco already are. Sacramento and Long Beach send UTC, so use `<column> at time zone 'America/Los_Angeles'`.
- Compute `response_hours` from times that have a zone, or the March and November clock changes add or remove an hour. Sacramento's and Long Beach's raw times have one. LA's and San Francisco's need `at time zone 'America/Los_Angeles'` first.

## Tests

- `service_request_id`: `unique` and `not_null`
- `is_open`: `not_null`. Join the status map with a left join, so a status you haven't mapped fails the build.

## Done when

1. `cd transform && uv run dbt build` passes.
2. One full Pacific day matches the city's own count. For a UTC city in December, that day starts and ends at 08:00 UTC.
3. The open count matches the city's.
4. Running the loader and `dbt build` again adds no duplicates.
5. The city's whole two years have been checked for statuses, departments, districts, points and closing times that the sample didn't show.
6. The `dbt-reviewer` agent finds nothing left to fix.
