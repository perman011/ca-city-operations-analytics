# CA City Operations Analytics

Compares how California cities handle 311 service requests: what people report, how fast each city closes it, and where the backlog builds up.

## Status on December 29, 2026

| Part | State |
|---|---|
| Loaders for Los Angeles, San Francisco, Sacramento, Long Beach and the weather | Built |
| dbt models and tests | Built. `data/city_ops.duckdb` holds all four cities over two years, and every check passes |
| Sending the finished tables to Google Sheets | Working. On December 29 all four sheets were filled, with row counts matching the database |
| Nightly run on GitHub Actions | Set up, once a day at 11:17 UTC. The Actions tab shows how each run went |
| Tableau dashboard | On hold. [dashboard/README.md](dashboard/README.md) says how to build it, untested |
| Change-history table (SCD 2) and Databricks | Not built |

Requests made in the two years that build covers:

| City | Requests |
|---|---|
| Los Angeles | 4,515,021 |
| San Francisco | 1,756,371 |
| Sacramento | 1,184,395 |
| Long Beach | 141,592 |
| All four | 7,597,379 |

Each request was checked against its city that day, by number, status, created time and closed time. They all matched, except 87 that Sacramento has since removed and a few that changed or arrived after our pull.

## How it works

1. **Ingest (bronze):** Python and dlt call each city's public API, and Open-Meteo for the weather, and save raw Parquet files.
2. **Clean and combine (silver):** dbt reads those files into DuckDB, cleans each city and puts them in one model.
3. **Shape (gold):** a small star schema, and wide tables for the dashboard.
4. **Publish:** a script copies the wide tables to Google Sheets.
5. **Show:** Tableau Public will read the sheets for the charts and the map.

The loaders, the models and the publish script have tests.

## Run it

You need [uv](https://docs.astral.sh/uv/). Then, from the project folder:

```bash
uv sync
```

### Try a small sample

A build needs every city and the weather. Load them into `data/trial`, then build a separate database from those files:

```bash
uv run python ingestion/san_francisco.py --since 2026-12-14 \
    --pipeline san_francisco_trial --raw-dir data/trial/raw --state-dir data/trial/state
uv run python ingestion/los_angeles.py --since 2026-12-14 --system new \
    --pipeline los_angeles_trial --raw-dir data/trial/raw --state-dir data/trial/state
uv run python ingestion/los_angeles.py --since 2025-07-01 --system old \
    --pipeline los_angeles_trial --raw-dir data/trial/raw --state-dir data/trial/state
uv run python ingestion/sacramento.py --since 2026-12-14 \
    --pipeline sacramento_trial --raw-dir data/trial/raw --state-dir data/trial/state
uv run python ingestion/long_beach.py --since 2026-12-14 \
    --pipeline long_beach_trial --raw-dir data/trial/raw --state-dir data/trial/state
uv run python ingestion/weather.py --since 2026-12-14 \
    --pipeline weather_trial --raw-dir data/trial/raw --state-dir data/trial/state
(cd transform && uv run dbt build --target trial --vars '{raw_path: ../data/trial/raw}')
```

- Los Angeles's old system took its last request on November 3, 2025, so its sample needs an earlier date. With a later one nothing is saved, and the build fails.
- Run a second time, the San Francisco, Los Angeles and Sacramento loaders only fetch what changed, so an earlier `--since` doesn't go further back. Use a new `--pipeline` name for that.

### The real load

```bash
uv run python ingestion/san_francisco.py
uv run python ingestion/los_angeles.py
uv run python ingestion/sacramento.py
uv run python ingestion/long_beach.py
uv run python ingestion/weather.py
(cd transform && uv run dbt build)
```

- The first run loads two years. Later runs only fetch what changed. Long Beach and the weather are fetched whole each time.
- Every loader takes `--since`, `--pipeline`, `--raw-dir` and `--state-dir`. Los Angeles also takes `--system new`, `old` or `both` (the default).
- Close any DuckDB window open on `data/city_ops.duckdb` first, or dbt can't write to it.
- Los Angeles starts a new dataset each year. The 2027 one has to be added to `ingestion/los_angeles.py` in January. Until then the loader prints a warning and misses 2027 requests.

### Test

```bash
uv run python -m unittest discover -s ingestion/tests -t .   # the loaders
uv run python -m unittest publish.tests.test_to_sheets       # the publish script
(cd transform && uv run dbt build)                           # the models' tests run with every build
```

GitHub runs in UTC, and some mistakes about days only show there. So run these again with `TZ=UTC` right before `uv`.

### Send the tables to Google Sheets

This needs a Google service account and one spreadsheet for each table, set up once as [publish/README.md](publish/README.md) describes. After a build:

```bash
uv run python publish/to_sheets.py
```

Its tests use a stand-in for Google. It first ran against Google on December 29, 2026. The biggest table, the map, uses 36.6% of the 10,000,000 cells a spreadsheet holds.

### The nightly run

[.github/workflows/nightly.yml](.github/workflows/nightly.yml) loads everything and builds once a day at 11:17 UTC, and sends the tables to Google Sheets. It needs the secret and the four variables listed in [publish/README.md](publish/README.md). To run it by hand, use **Run workflow** on the Actions tab.

Sacramento's data terms are still to be read. The raw files the run keeps in the GitHub Actions cache aren't private in a public repository. And GitHub turns the schedule off after 60 days without activity in the repository.

Los Angeles raw files made before the loader began cutting departments down still hold people's names. They must be loaded again before any of them is cached or published. The loader only adds files, so first delete `data/raw/los_angeles` and `data/state/los_angeles`, or move them out of `data/raw` and `data/state` altogether. The nightly run caches both folders whole, so a renamed copy left in them would be cached with its names.

## Where things are

| Folder | What it holds |
|---|---|
| `ingestion/` | One dlt loader for each city, and one for the weather |
| `transform/` | The dbt project: bronze, silver and gold |
| `publish/` | The script that sends the finished tables to Google Sheets |
| `dashboard/` | How to build the Tableau dashboard. There's no workbook yet |
| `data/` | Local data files, kept out of git |
| `docs/` | Which city column feeds each shared one, and the proposed nightly run |
| `.claude/` | The Claude Code skill and agents used to build the project |

## Data and licences

| Source | Licence |
|---|---|
| Los Angeles | CC0 (public domain) |
| San Francisco | PDDL (public domain) |
| Long Beach | CC BY 4.0: credit required |
| Sacramento | The city's own Open Data Terms of Use, still to be read |
| Weather | [Weather data by Open-Meteo.com](https://open-meteo.com/), CC BY 4.0. The free API is for non-commercial use only |

The credit lines for the dashboard are in [dashboard/README.md](dashboard/README.md).

Goals, decisions and rules are in [CONTEXT.md](CONTEXT.md).
