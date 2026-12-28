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
| `transform/models/staging/stg_<city_id>__requests.sql` | One row per request, shared columns only |
| `transform/models/staging/stg_<city_id>__requests.yml` | Tests |
| `transform/seeds/status_map.csv` | The city's statuses: `city_id,status,outcome` |
| `transform/models/intermediate/int_service_requests.sql` | The city, added with `union all by name` |

The first city creates the last two files. Marts don't change.

`outcome` is `open`, `closed` (finished work) or `other` (cancelled or duplicate). If you can't tell which a status is, list it under "Still open" in CONTEXT.md.

## Loader

- Save Parquet to `data/raw/<city_id>/requests/`, and keep dlt's state in `data/state/`. Append each pull. Long Beach has no update column, so load all of it and replace the last copy (`write_disposition="replace"`).
- Run it from the project root, so dlt reads `.dlt/config.toml`.
- Raw files get published as GitHub releases, so leave out names, free text and addresses, and round lat/long, here. Rounding and dropping addresses are still proposed in CONTEXT.md. Rounding can't be undone without loading again, so confirm both before the first real load.
- LA and San Francisco: give each time column its own setting. One dict shared by several columns only reaches one of them.

```python
times = {c: {"data_type": "timestamp", "timezone": False}
         for c in ("requested_datetime", "updated_datetime", "closed_date")}
```

- Sacramento (ArcGIS) reports errors with HTTP 200 and sends at most 2,000 rows a call. Check the reply for `error`, and page by `OBJECTID`.
- Ask Sacramento for `outSR=4326`. Without it, points arrive in metres, and rounding them to 3 decimals hides nothing.

## Staging

- Staging models are tables, set in `dbt_project.yml`. A view would store the Parquet path and only work from inside `transform/`.
- Read the raw files with `read_parquet('../data/raw/<city_id>/requests/*.parquet', union_by_name = true)`.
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
5. The `dbt-reviewer` agent finds nothing left to fix.
