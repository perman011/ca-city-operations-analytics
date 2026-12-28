# CA City Operations Analytics

Compares how California cities handle 311 service requests: what people report, how fast each city closes it, and where the backlog builds up.

**Status:** the project is set up. The San Francisco pipeline comes next.

## Cities

Planned: Los Angeles, San Francisco, Sacramento and Long Beach. Together they have about 7.6 million requests over the last two years.

## How it works

1. **Ingest:** Python and dlt call each city's public API and save raw Parquet files.
2. **Store:** DuckDB loads the raw files.
3. **Transform:** dbt cleans each city, combines them into one model, and tests the result.
4. **Show:** Tableau Public shows the charts and the map.

GitHub Actions will run the pipeline every night.

## Run it

You need [uv](https://docs.astral.sh/uv/). Then, from the project folder:

```bash
uv sync
```

```bash
cd transform && uv run dbt debug
```

## Where things are

| Folder | What it holds |
|---|---|
| `ingestion/` | One dlt script per city |
| `transform/` | The dbt project: staging, intermediate and marts |
| `publish/` | Sends the final tables to Google Sheets for Tableau |
| `dashboard/` | Tableau workbook and screenshots |
| `data/` | Local data files, kept out of git |
| `docs/` | Decisions, and notes on each city's data |
| `.claude/` | The Claude Code skill and agents used to build the project |

Goals, decisions and rules are in [CONTEXT.md](CONTEXT.md).
