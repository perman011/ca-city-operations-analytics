"""Send the finished tables to Google Sheets, where Tableau Public can read them.

Run from the project root, after dbt has built the tables:

    uv run python publish/to_sheets.py

publish/README.md has the one-time setup.
"""

import argparse
import os
import random
import sys
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import gspread
import requests
from google.auth.exceptions import TransportError
from gspread.utils import rowcol_to_a1

DATABASE = Path("data/city_ops.duckdb")
KEY_FILE_VARIABLE = "GOOGLE_SERVICE_ACCOUNT_FILE"
# Each table has a spreadsheet of its own, whose ID is in this variable.
SHEET_VARIABLES = {
    "gold.fct_daily_city_operations": "SHEET_ID_DAILY",
    "gold.fct_request_map": "SHEET_ID_MAP",
    "gold.fct_response_times": "SHEET_ID_RESPONSE",
    "gold.fct_daily_weather": "SHEET_ID_WEATHER",
}
# Enough to write to sheets shared with the account, and nothing in Drive.
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
# Rows in one call to Google, the header included.
BATCH_ROWS = 5_000
# The most cells Google allows in one spreadsheet.
CELL_LIMIT = 10_000_000
# Google gives up on a request after 180 seconds, so wait a little longer than that.
TIMEOUT_SECONDS = 190
# Google allows 60 writes a minute for each account. Eight tries wait over two minutes in all.
ATTEMPTS = 8
MAX_WAIT_SECONDS = 64


class RetryingHTTPClient(gspread.HTTPClient):
    """gspread's HTTP client, with a time limit on each request and a few more tries.

    Every request here can safely be sent twice: it only reads, or sets a size or cells to
    values that don't depend on what was there. (gspread's BackOffHTTPClient isn't used: it
    never gives up, and misses a server error whose body isn't JSON.)
    """

    def __init__(self, auth, session=None):
        super().__init__(auth, session)
        self.set_timeout(TIMEOUT_SECONDS)

    def request(self, *args, **kwargs):
        for retry in range(ATTEMPTS - 1):
            try:
                return super().request(*args, **kwargs)
            except gspread.exceptions.APIError as error:
                # Ask the reply: gspread's own error.code is -1 when the body isn't JSON.
                status = error.response.status_code
                if status not in (408, 429) and status < 500:
                    raise
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,  # cut off while the reply arrived
                TransportError,  # google-auth's, for the same while signing in
            ):
                pass
            # Twice as long each time, plus a random part so that runs don't fall into step.
            time.sleep(min(2 ** retry, MAX_WAIT_SECONDS) + random.random())
        return super().request(*args, **kwargs)  # the last try: whatever it raises stands


def as_cell(value):
    """A database value as the Sheets API takes it."""
    if value is None:
        return ""
    if isinstance(value, date):  # a datetime is a date too
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def sign_in(key_file: str):
    """A Google client. It sends nothing until a sheet is opened."""
    try:
        return gspread.service_account(
            filename=key_file, scopes=SCOPES, http_client=RetryingHTTPClient
        )
    except Exception as error:
        # What the library says could quote the file, so only the kind of error is shown.
        sys.exit(
            f"Couldn't use the key file named by {KEY_FILE_VARIABLE} "
            f"({type(error).__name__}). Nothing was sent."
        )


def describe(error: Exception) -> str:
    """The kind of error and the HTTP status. None of its words: they'd reach a public log."""
    # For a 403 or 404 gspread raises another error, and Google's reply stays on its cause.
    for source in (error, error.__cause__):
        status = getattr(getattr(source, "response", None), "status_code", None)
        if status:
            return f"{type(error).__name__}, HTTP {status}"
    return f"{type(error).__name__}, no HTTP status"


def check_size(database, table: str) -> None:
    """Stop the run if the table is empty, or too big for a spreadsheet with its header row."""
    rows = database.execute(f"select count(*) from {table}").fetchone()[0]
    if rows == 0:
        sys.exit(
            f"{table} has no rows, and a header alone would replace what its sheet holds. "
            "Nothing was sent."
        )
    columns = len(database.execute(f"select * from {table} limit 0").description)
    cells = (rows + 1) * columns
    if cells > CELL_LIMIT:
        sys.exit(
            f"{table} is too big for a spreadsheet: {rows:,} rows, a header row and "
            f"{columns} columns make {cells:,} cells, and the limit is {CELL_LIMIT:,}. "
            "Nothing was sent."
        )


def send(database, table: str, worksheet) -> None:
    """Replace what is on the worksheet with the table."""
    result = database.execute(f"select * from {table}")
    header = [column[0] for column in result.description]
    rows = [header, *([as_cell(value) for value in row] for row in result.fetchall())]
    worksheet.resize(rows=len(rows), cols=len(header))
    worksheet.clear()
    for start in range(0, len(rows), BATCH_ROWS):
        batch = rows[start:start + BATCH_ROWS]
        last_cell = rowcol_to_a1(start + len(batch), len(header))
        worksheet.update(
            values=batch, range_name=f"A{start + 1}:{last_cell}", value_input_option="RAW"
        )
    print(f"Sent {table}: {len(rows) - 1:,} rows.")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database", type=Path, default=DATABASE,
                        help=f"DuckDB file to read (default: {DATABASE})")
    args = parser.parse_args(argv)

    key_file = os.environ.get(KEY_FILE_VARIABLE)
    if not key_file:
        sys.exit(
            f"Set {KEY_FILE_VARIABLE} to the path of the service account's key file. "
            "Nothing was sent."
        )
    # The value isn't shown: it could be the key itself, put where the path belongs.
    # (Path.is_file would raise on a name that long, and quote it.)
    if not os.path.isfile(key_file):
        sys.exit(f"{KEY_FILE_VARIABLE} isn't the path of a file. Nothing was sent.")

    wanted = {}
    for table, variable in SHEET_VARIABLES.items():
        sheet_id = os.environ.get(variable)  # GitHub passes an unset variable as ""
        if sheet_id:
            wanted[table] = sheet_id
        else:
            print(f"Skipped {table}: {variable} is not set.")

    if not args.database.is_file():
        sys.exit(
            f"No database at {args.database}. Run this from the project root after dbt build, "
            "or pass --database. Nothing was sent."
        )
    with duckdb.connect(str(args.database), read_only=True) as database:
        # Every table is checked first, so one that doesn't fit leaves every sheet as it was.
        for table in wanted:
            try:
                check_size(database, table)
            except duckdb.CatalogException:
                sys.exit(
                    f"{table} isn't in {args.database}. Build it with dbt first, or unset "
                    f"{SHEET_VARIABLES[table]}. Nothing was sent."
                )

        client = sign_in(key_file)
        # A failure shows its message alone: a traceback would carry Google's reply into the
        # log. Every sheet is opened before the first write, so a wrong ID, or a sheet that
        # isn't shared, changes nothing.
        worksheets = {}
        for table, sheet_id in wanted.items():
            try:
                worksheets[table] = client.open_by_key(sheet_id).sheet1
            except Exception as error:
                sys.exit(
                    f"Couldn't open the sheet for {table} ({describe(error)}). Nothing was sent."
                )
        for table, worksheet in worksheets.items():
            try:
                send(database, table, worksheet)
            except Exception as error:
                sys.exit(
                    f"Sending {table} stopped ({describe(error)}). Its sheet may be incomplete, "
                    "and no later table was sent. Run this again."
                )


if __name__ == "__main__":
    main()
