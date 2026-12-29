"""Load San Francisco's 311 requests from data.sf.gov into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/san_francisco.py

The first run loads two years, month by month. Later runs load the rows that changed
since the last run. For a trial that leaves the real load alone:

    uv run python ingestion/san_francisco.py --since 2026-12-14 \\
        --pipeline sf_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
import pyarrow.parquet as pq
from dlt.sources.helpers import requests

CITY_ID = "san_francisco"
URL = "https://data.sf.gov/resource/vw6y-z8j6.json"
PAGE_SIZE = 50_000
# Read the last day again, in case the city publishes a change late.
OVERLAP_SECONDS = 24 * 60 * 60

# Only these columns are pulled: no names, free text or street addresses.
COLUMNS = (
    "service_request_id",
    "requested_datetime",
    "closed_date",
    "updated_datetime",
    "status_description",
    "agency_responsible",
    "service_name",
    "supervisor_district",
    "analysis_neighborhood",
    "lat",
    "long",
)

# Times arrive as Pacific with no time zone. Each column needs its own dict.
TIME_COLUMNS = ("requested_datetime", "closed_date", "updated_datetime")
HINTS = {column: {"data_type": "text"} for column in COLUMNS}
for column in TIME_COLUMNS:
    HINTS[column] = {"data_type": "timestamp", "timezone": False}
for column in ("lat", "long"):
    HINTS[column] = {"data_type": "double"}


def clean_row(row: dict) -> dict:
    """Keep only the columns we need, parse the times and round the point to about 100 m."""
    kept = {column: row.get(column) for column in COLUMNS}
    for column in TIME_COLUMNS:
        value = kept[column]
        kept[column] = datetime.fromisoformat(value) if value else None
    for column in ("lat", "long"):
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
    return (
        f"requested_datetime >= '{start}T00:00:00' "
        f"AND requested_datetime < '{end}T00:00:00'"
    )


def changed_since(bookmark: str | datetime, since: date) -> str:
    # dlt can hand the bookmark back with a space; the city only accepts the T form.
    when = datetime.fromisoformat(str(bookmark))
    return (
        f"updated_datetime >= '{when:%Y-%m-%dT%H:%M:%S}' "
        f"AND requested_datetime >= '{since}T00:00:00'"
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
    condition = where
    while True:
        rows = get(
            {
                "$select": ",".join(COLUMNS),
                "$where": condition,
                "$order": f"{order_by}, service_request_id",
                "$limit": page_size,
            }
        )
        if rows:
            yield rows
        if len(rows) < page_size:
            return
        last_value, last_id = rows[-1][order_by], rows[-1]["service_request_id"]
        condition = (
            f"({where}) AND ({order_by} > '{last_value}' OR "
            f"({order_by} = '{last_value}' AND service_request_id > {last_id}))"
        )


@dlt.resource(name="requests", write_disposition="append", columns=HINTS)
def service_requests(
    since: date,
    until: date,
    updated=dlt.sources.incremental(
        "updated_datetime", lag=OVERLAP_SECONDS, on_cursor_value_missing="include"
    ),
):
    if updated.start_value is None:  # first load
        queries = [
            (made_between(start, end), "requested_datetime")
            for start, end in month_windows(since, until)
        ]
    else:
        queries = [(changed_since(updated.start_value, since), "updated_datetime")]

    for where, order_by in queries:
        for page in pages(where, order_by):
            yield [clean_row(row) for row in page]


def main() -> None:
    today = datetime.now(ZoneInfo("America/Los_Angeles")).date()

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
    # A run that stopped part way leaves its rows waiting, and dlt would load only those
    # and never ask for this run's. So load them first: files are only added to, and
    # nothing is lost. With nothing waiting, this does nothing.
    earlier = pipeline.run(loader_file_format="parquet")
    # Counted in the files, as dlt has no row count after a failed write. A file's name
    # starts with the id of the load that wrote it.
    left = sum(
        pq.read_metadata(file).num_rows
        for load_id in (earlier.loads_ids if earlier else [])
        for file in (args.raw_dir / CITY_ID / "requests").glob(f"{load_id}.*.parquet")
    )
    if left:
        print(f"{left} rows left by an earlier run were loaded first")
    pipeline.run(
        service_requests(args.since, today + timedelta(days=1)),
        loader_file_format="parquet",
    )
    rows = pipeline.last_trace.last_normalize_info.row_counts.get("requests", 0)
    print(f"{rows} rows loaded into {args.raw_dir / CITY_ID / 'requests'}")


if __name__ == "__main__":
    main()
