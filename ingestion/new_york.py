"""Load New York's 311 requests from data.cityofnewyork.us into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/new_york.py

The first run loads two years, month by month. Later runs load the rows that changed
since the last run. For a trial that leaves the real load alone:

    uv run python ingestion/new_york.py --since 2026-12-14 \\
        --pipeline new_york_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
import duckdb
import pyarrow.parquet as pq
from dlt.sources.helpers import requests

CITY_ID = "new_york"
URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
PAGE_SIZE = 50_000
# Read the last day again, in case the city publishes a change late.
OVERLAP_SECONDS = 24 * 60 * 60
NEW_YORK = ZoneInfo("America/New_York")

# Only these columns are pulled: no names, free text or street addresses. incident_zip and
# open_data_channel_type stay in the raw files only, for later work.
COLUMNS = (
    "unique_key",
    "created_date",
    "closed_date",
    "system_updated_at",  # the city's :updated_at
    "status",
    "agency_name",
    "complaint_type",
    "council_district",
    "community_board",
    "latitude",
    "longitude",
    "incident_zip",
    "open_data_channel_type",
)

# created_date and closed_date arrive as New York time with no zone, :updated_at as UTC.
TIME_COLUMNS = ("created_date", "closed_date", "system_updated_at")
# Without a type, dlt leaves out a column that has no value. Each column needs its own dict.
HINTS = {column: {"data_type": "text"} for column in COLUMNS}
for column in TIME_COLUMNS:
    HINTS[column] = {"data_type": "timestamp", "timezone": column == "system_updated_at"}
for column in ("latitude", "longitude"):
    HINTS[column] = {"data_type": "double"}
# The city re-stamps rows that haven't changed, so a row is saved again only when one of
# these differs: every column but the stamp.
COMPARED = tuple(column for column in COLUMNS if column != "system_updated_at")
# What is asked for: the same columns, with the city's row stamp under our name.
SELECT = ",".join(
    ":updated_at as system_updated_at" if column == "system_updated_at" else column
    for column in COLUMNS
)


def clean_row(row: dict) -> dict:
    """Keep only the columns we need, parse the times and round the point to about 100 m."""
    kept = {column: row.get(column) for column in COLUMNS}
    for column in TIME_COLUMNS:
        value = kept[column]
        kept[column] = datetime.fromisoformat(value) if value else None
    for column in ("latitude", "longitude"):
        value = kept[column]
        kept[column] = None if value in (None, "") else round(float(value), 3)
    return kept


def two_years_before(day: date) -> date:
    """The same day two years earlier. February 29 becomes February 28."""
    try:
        return day.replace(year=day.year - 2)
    except ValueError:
        return day.replace(year=day.year - 2, day=28)


def month_windows(start: date, end: date) -> Iterator[tuple[date, date]]:
    """Cut start to end (end not included) at month boundaries."""
    while start < end:
        next_month = (start.replace(day=1) + timedelta(days=32)).replace(day=1)
        yield start, min(next_month, end)
        start = next_month


def made_between(start: date, end: date) -> str:
    return f"created_date >= '{start}T00:00:00' AND created_date < '{end}T00:00:00'"


def changed_since(bookmark: str | datetime, since: date) -> str:
    # dlt can hand the bookmark back with a space or in another zone; the city reads UTC.
    when = datetime.fromisoformat(str(bookmark)).astimezone(timezone.utc)
    return (
        f":updated_at >= '{when:%Y-%m-%dT%H:%M:%S}Z' "
        f"AND created_date >= '{since}T00:00:00'"
    )


def fetch(params: dict) -> list[dict]:
    """One page from the city. dlt's requests helper retries busy or broken replies."""
    response = requests.get(URL, params=params, timeout=180)
    response.raise_for_status()
    return response.json()


def pages(where: str, order_by: str, get=fetch, page_size: int = PAGE_SIZE) -> Iterator[list[dict]]:
    """Every row that matches, ordered by (order_by, request number).

    Each page starts after the last row read. Counting rows instead would skip some
    when a row changes, and so moves, in the middle of a load.
    """
    key = "system_updated_at" if order_by == ":updated_at" else order_by  # its name in a row
    condition = where
    while True:
        rows = get(
            {
                "$select": SELECT,
                "$where": condition,
                "$order": f"{order_by}, unique_key",
                "$limit": page_size,
            }
        )
        if rows:
            yield rows
        if len(rows) < page_size:
            return
        last_value, last_number = rows[-1][key], rows[-1]["unique_key"]
        condition = (
            f"({where}) AND ({order_by} > '{last_value}' OR "
            f"({order_by} = '{last_value}' AND unique_key > '{last_number}'))"
        )


def newest_saved(folder: Path, numbers: list[str]) -> dict[str, tuple]:
    """The newest saved version of each of these requests, as its values in COMPARED.
    Newest is the order the staging model keeps.
    """
    files = [str(file) for file in folder.glob("*.parquet")]
    if not files:
        return {}
    with duckdb.connect() as con:
        found = con.execute(
            f"select {', '.join(COMPARED)} "
            "from read_parquet($files, union_by_name = true) "
            "where unique_key in (select unnest($numbers)) "
            "qualify row_number() over (partition by unique_key "
            "order by system_updated_at desc, _dlt_load_id desc) = 1",
            {"files": files, "numbers": numbers},
        ).fetchall()
    return {row[0]: row for row in found}  # unique_key comes first


def new_or_changed(rows: list[dict], folder: Path) -> list[dict]:
    """The rows that aren't saved yet, or differ from their newest saved version."""
    saved = newest_saved(folder, [row["unique_key"] for row in rows])
    return [
        row for row in rows
        if tuple(row[column] for column in COMPARED) != saved.get(row["unique_key"])
    ]


@dlt.resource(name="requests", write_disposition="append", columns=HINTS)
def service_requests(
    since: date,
    until: date,
    folder: Path,  # the saved files
    updated=dlt.sources.incremental(
        "system_updated_at", lag=OVERLAP_SECONDS, on_cursor_value_missing="include"
    ),
):
    if updated.start_value is None:  # first load
        queries = [
            (made_between(start, end), "created_date")
            for start, end in month_windows(since, until)
        ]
    else:
        queries = [(changed_since(updated.start_value, since), ":updated_at")]

    # dlt moves its bookmark from the rows it is handed, and unchanged rows are never
    # handed over, so it is moved here from every row read. advance(None) switches off
    # dlt's own filter. The bookmark is read from where it is stored, without the 24 h off.
    newest = updated.get_state()["last_value"]
    updated.advance(None)
    for where, order_by in queries:
        for page in pages(where, order_by):
            read = [clean_row(row) for row in page]
            times = [newest, *(row["system_updated_at"] for row in read)]
            newest = max(filter(None, times), default=None)
            rows = new_or_changed(read, folder)
            if rows:
                yield rows
    updated.advance(newest)


def main() -> None:
    today = datetime.now(NEW_YORK).date()

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", type=date.fromisoformat, default=two_years_before(today),
                        help="oldest day to load (default: two years ago)")
    parser.add_argument("--pipeline", default=CITY_ID, help="dlt pipeline name")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--state-dir", type=Path, default=Path("data/state"))
    args = parser.parse_args()

    pipeline = dlt.pipeline(
        pipeline_name=args.pipeline,
        pipelines_dir=str(args.state_dir.resolve()),
        destination=dlt.destinations.filesystem(bucket_url=str(args.raw_dir.resolve())),
        dataset_name=CITY_ID,
    )
    folder = args.raw_dir / CITY_ID / "requests"
    # A run that stopped part way leaves its rows waiting, and dlt would load only those
    # and never ask for this run's. So load them first: files are only added to, and
    # nothing is lost. It also lets this run compare against them.
    earlier = pipeline.run(loader_file_format="parquet")
    # Counted in the files, as dlt has no row count after a failed write. A file's name
    # starts with the id of the load that wrote it.
    left = sum(
        pq.read_metadata(file).num_rows
        for load_id in (earlier.loads_ids if earlier else [])
        for file in folder.glob(f"{load_id}.*.parquet")
    )
    if left:
        print(f"{left} rows left by an earlier run were loaded first")
    pipeline.run(
        service_requests(args.since, today + timedelta(days=1), folder),
        loader_file_format="parquet",
    )
    rows = pipeline.last_trace.last_normalize_info.row_counts.get("requests", 0)
    print(f"{rows} rows loaded into {folder}")


if __name__ == "__main__":
    main()
