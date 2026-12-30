# Working in this project

Goals, decisions and rules are in the project context:

@CONTEXT.md

## Commands

| To do this | Run |
|---|---|
| Install packages | `uv sync` |
| Add a package | `uv add <name>` |
| Load San Francisco | `uv run python ingestion/san_francisco.py` (from the project root) |
| Load Los Angeles | `uv run python ingestion/los_angeles.py` (`--system new`, `old` or `both`) |
| Load Sacramento | `uv run python ingestion/sacramento.py` |
| Load Long Beach | `uv run python ingestion/long_beach.py` |
| Load Chicago | `uv run python ingestion/chicago.py` |
| Load New York | `uv run python ingestion/new_york.py` |
| Load the weather | `uv run python ingestion/weather.py` |
| Try a small sample | run all seven loaders with `--since <date> --pipeline <loader>_trial --raw-dir data/trial/raw --state-dir data/trial/state` (Los Angeles: `--system new`, then `--system old --since 2025-07-01`), then `dbt build --target trial --vars '{raw_path: ../data/trial/raw}'` |
| Test the loaders | `uv run python -m unittest discover -s ingestion/tests -t .` |
| Test the publish script | `uv run python -m unittest publish.tests.test_to_sheets` |
| Check the database connection | `cd transform && uv run dbt debug` |
| Build and test everything | `cd transform && uv run dbt build` |
| Build and test in UTC, as GitHub does | put `TZ=UTC` right before `uv` in the test and build commands, such as `cd transform && TZ=UTC uv run dbt build`. Some day mistakes only show there |
| Build one model and what depends on it | `cd transform && uv run dbt build --select <model>+` |
| Send the tables to Google Sheets | `uv run python publish/to_sheets.py` (setup in `publish/README.md`) |
| Look inside the database | `duckdb -readonly data/city_ops.duckdb` from the project root (needs `brew install duckdb` once). Type `.quit` before the next `dbt build` |

- Run dbt from inside `transform/`. The database path in `profiles.yml` is relative to that folder, so dbt can't find the database from anywhere else.
- A sample build with `--target trial` goes to `data/trial/city_ops.duckdb`, so the real tables stay.
- Use `dbt-core` 1.12, the version tested in this project, not the package called `dbt`. Whether to move to dbt 2 is still open.

## Skill and agents

| Name | Use it |
|---|---|
| `add-city` skill | When adding or changing a city |
| `source-scout` agent | To check a new city's data before building anything |
| `dbt-reviewer` agent | Before committing anything in `transform/` |

## How to work here

- Suggest first, with one clear pick, and wait for a yes before building something new.
- Explain in plain words, with a real example where one helps.
- Items under "Proposed" in CONTEXT.md aren't agreed yet. Don't present them as decided.
- When a decision changes, update CONTEXT.md in the same change.
- Check a number against the city's API before writing it down.
- City APIs time out on big counts. Ask for smaller date ranges and add them up.
- Ask before committing, pushing or publishing.
