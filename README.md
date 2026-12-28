# CA City Operations Analytics

Compares how California cities handle 311 service requests: what people report, how fast each city closes it, and where the backlog builds up.

**Status:** San Francisco runs from the city's API to the final tables, checked on a two-week sample. The full two-year load, the Tableau dashboard, the other cities and the nightly run come next.

## Cities

Planned: Los Angeles, San Francisco, Sacramento and Long Beach. Together they have about 7.6 million requests over the last two years.

## How it works

1. **Ingest (bronze):** Python and dlt call each city's public API and save raw Parquet files.
2. **Clean and combine (silver):** dbt reads those files into DuckDB, cleans each city and puts them in one model.
3. **Shape (gold):** a small star schema, and wide tables for the dashboard.
4. **Show:** Tableau Public shows the charts and the map.

The loader and the models have tests.

GitHub Actions will run the pipeline every night.

## Run it

You need [uv](https://docs.astral.sh/uv/). Then, from the project folder:

```bash
uv sync
```

To try it on a small sample, load the requests made since a recent date and build from them:

```bash
uv run python ingestion/san_francisco.py --since 2026-12-14 --pipeline sf_trial --raw-dir data/trial/raw --state-dir data/trial/state
```

```bash
(cd transform && uv run dbt build --vars '{raw_path: ../data/trial/raw}')
```

For the real thing, load two years and then build. Later runs only fetch what changed.

```bash
uv run python ingestion/san_francisco.py
```

```bash
(cd transform && uv run dbt build)
```

To test the loader:

```bash
uv run python -m unittest discover -s ingestion/tests -t .
```

## Where things are

| Folder | What it holds |
|---|---|
| `ingestion/` | One dlt script per city |
| `transform/` | The dbt project: bronze, silver and gold |
| `publish/` | Will send the final tables to Google Sheets for Tableau (not built yet) |
| `dashboard/` | Tableau workbook and screenshots |
| `data/` | Local data files, kept out of git |
| `docs/` | Decisions, and notes on each city's data |
| `.claude/` | The Claude Code skill and agents used to build the project |

Goals, decisions and rules are in [CONTEXT.md](CONTEXT.md).
