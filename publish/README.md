# Send the tables to Google Sheets

`to_sheets.py` copies the finished (gold) tables into Google Sheets, where Tableau Public can
read them. Each table goes into a spreadsheet of its own.

| Table | Variable that holds its spreadsheet ID |
|---|---|
| `gold.fct_daily_city_operations` | `SHEET_ID_DAILY` |
| `gold.fct_request_map` | `SHEET_ID_MAP` |
| `gold.fct_response_times` | `SHEET_ID_RESPONSE` |
| `gold.fct_daily_weather` | `SHEET_ID_WEATHER` |

## Set up once

You need a Google account.

1. At [console.cloud.google.com](https://console.cloud.google.com), create a project.
2. Turn on the Google Sheets API for it: search for "Google Sheets API" and press **Enable**.
3. Create a service account under **IAM & Admin > Service Accounts**. It's a sign-in for a
   program instead of a person. It needs no roles.
4. Create its key: open the account, then **Keys > Add key > Create new key > JSON**. A file
   downloads. Keep it outside this project folder, and never commit or share it: whoever has it
   can change your sheets. Rename it so it ends in `.key.json`. Git is set to ignore such files,
   in case a copy lands in the project.
5. In Google Sheets, create one empty spreadsheet for each table. Share each one with the service
   account's email (it ends in `.iam.gserviceaccount.com`) as **Editor**.
6. Copy each spreadsheet's ID from its address: the long part between `/d/` and `/edit`.

## Run it

Build the tables first, with `(cd transform && uv run dbt build)`. Then, from the project root:

```bash
export GOOGLE_SERVICE_ACCOUNT_FILE="$HOME/keys/city-ops.key.json"   # where your key file is
export SHEET_ID_DAILY="..."
export SHEET_ID_MAP="..."
export SHEET_ID_RESPONSE="..."
export SHEET_ID_WEATHER="..."
uv run python publish/to_sheets.py
```

- A table with no ID set is skipped.
- Each run empties the **first tab** of each spreadsheet and fills it again, so keep nothing of
  your own on that tab.
- Nothing is written if a table has no rows or needs more than the 10,000,000 cells a
  spreadsheet holds, or if any sheet can't be opened.
- When Google is busy or the connection drops, a request is sent again, waiting longer each time,
  up to eight tries.
- If opening or filling a sheet fails, the message names the table, the kind of error and the
  HTTP status:
  - `HTTP 403`: the sheet isn't shared with the service account as **Editor**, or the Sheets API
    isn't turned on.
  - `HTTP 404`: the spreadsheet ID is wrong.
  - `RefreshError`: Google refused the key, for example because it was deleted. Create a new one.
  - If it stopped while sending a table, that sheet may be incomplete, and later tables weren't
    sent. Run it again.
- `--database <file>` reads a different DuckDB file from `data/city_ops.duckdb`.

## The nightly run

[.github/workflows/nightly.yml](../.github/workflows/nightly.yml) sends the tables once a day,
after loading and building. It takes its settings from the repository, under
**Settings > Secrets and variables > Actions**:

- A secret named `GOOGLE_SERVICE_ACCOUNT_JSON`, holding the whole text of the key file. Without
  it, the nightly run doesn't publish. With [gh](https://cli.github.com), this sets it:
  `gh secret set GOOGLE_SERVICE_ACCOUNT_JSON < your-key-file.json`
- Variables named `SHEET_ID_DAILY`, `SHEET_ID_MAP`, `SHEET_ID_RESPONSE` and `SHEET_ID_WEATHER`.
  GitHub shows their values in the run's log, which others can read in a public repository. An ID
  gives no access by itself, so don't share a sheet with "anyone with the link".

## Test

```bash
uv run python -m unittest publish.tests.test_to_sheets
```

The tests use a stand-in for Google, so they need no account or network.
