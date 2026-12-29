"""Load Long Beach's 311 requests from data.longbeach.gov into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/long_beach.py

The city has no column that shows changes, so every run loads every request made since
--since (two years ago unless said) and replaces the last copy. For a trial that leaves
the real load alone:

    uv run python ingestion/long_beach.py --since 2026-12-01 \\
        --pipeline long_beach_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
import json
from datetime import date, datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
from dlt.sources.helpers import requests

CITY_ID = "long_beach"
URL = "https://data.longbeach.gov/api/explore/v2.1/catalog/datasets/service-requests"
PACIFIC = ZoneInfo("America/Los_Angeles")

# Only these columns are pulled: no names, free text or street addresses.
COLUMNS = (
    "casenumber",
    "type",
    "status",
    "createddate",
    "closeddate",
    "citydistrict_c",
    "geolocation",  # saved as latitude and longitude
)
TEXT_COLUMNS = ("casenumber", "type", "status", "citydistrict_c")
# Times arrive as UTC with an offset, and keep it.
TIME_COLUMNS = ("createddate", "closeddate")

# Without a type, dlt leaves out a column that has no value. Each column needs its own dict.
HINTS = {column: {"data_type": "text"} for column in TEXT_COLUMNS}
for column in TIME_COLUMNS:
    HINTS[column] = {"data_type": "timestamp", "timezone": True}
for column in ("latitude", "longitude"):
    HINTS[column] = {"data_type": "double"}


def clean_row(row: dict) -> dict:
    """Keep only the columns we need, parse the times and round the point to about 100 m."""
    kept = {column: row.get(column) for column in TEXT_COLUMNS}
    for column in TIME_COLUMNS:
        value = row.get(column)
        kept[column] = datetime.fromisoformat(value) if value else None
    point = row.get("geolocation") or {}
    for column, key in (("latitude", "lat"), ("longitude", "lon")):
        value = point.get(key)
        kept[column] = None if value is None else round(float(value), 3)
    return kept


def two_years_before(day: date) -> date:
    """The same day two years earlier. February 29 becomes February 28."""
    try:
        return day.replace(year=day.year - 2)
    except ValueError:
        return day.replace(year=day.year - 2, day=28)


def made_since(day: date) -> str:
    """Requests made from the day's Pacific midnight on. The city keeps its times in UTC."""
    midnight = datetime.combine(day, time(), tzinfo=PACIFIC).astimezone(timezone.utc)
    return f"createddate >= date'{midnight:%Y-%m-%dT%H:%M:%SZ}'"


def fetch(path: str, params: dict):
    """One reply from the city. dlt's requests helper retries busy or broken replies."""
    response = requests.get(f"{URL}/{path}", params=params, timeout=180)
    response.raise_for_status()
    return response


def download(since: date) -> list[dict]:
    """Every request made since the day, or an error: never only a part of them.

    The city is asked how many there are first. Fewer different case numbers than that
    means a request is missing, and saving would throw away the copy from the last run.
    Counting lines would let a repeated one, or an error message, hide that. No rows
    at all is an error too, because replacing with nothing empties that copy.
    """
    where = made_since(since)
    counted = fetch("records", {"select": "count(*) as n", "where": where, "limit": 1})
    count = counted.json()["results"][0]["n"]
    export = fetch("exports/jsonl", {"select": ",".join(COLUMNS), "where": where})
    rows = [json.loads(line) for line in export.content.splitlines()]
    numbers = [row.get("casenumber") for row in rows]
    if not all(numbers):
        raise RuntimeError("A line of the export has no casenumber. Nothing was saved.")
    sent = len(set(numbers))
    if not rows or sent < count:
        raise RuntimeError(f"The city counted {count} requests and sent {sent}. Nothing was saved.")
    return [clean_row(row) for row in rows]


@dlt.resource(name="requests", write_disposition="replace", columns=HINTS)
def service_requests(rows: list[dict]):
    yield rows


def options(today: date) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", type=date.fromisoformat, default=two_years_before(today),
                        help="oldest day to load (default: two years ago)")
    parser.add_argument("--pipeline", default=CITY_ID, help="dlt pipeline name")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--state-dir", type=Path, default=Path("data/state"))
    return parser.parse_args()


def main() -> None:
    args = options(datetime.now(PACIFIC).date())
    # All of it is downloaded and checked before dlt is touched, so a failure saves nothing.
    rows = download(args.since)

    pipeline = dlt.pipeline(
        pipeline_name=args.pipeline,
        pipelines_dir=str(args.state_dir.resolve()),
        destination=dlt.destinations.filesystem(bucket_url=str(args.raw_dir.resolve())),
        dataset_name=CITY_ID,
    )
    # A run that stopped part way leaves its rows waiting, and dlt would load those and
    # skip these. This download replaces them, so drop them.
    pipeline.abort_packages()
    pipeline.run(service_requests(rows), loader_file_format="parquet")
    saved = pipeline.last_trace.last_normalize_info.row_counts.get("requests", 0)
    print(f"{saved} rows loaded into {args.raw_dir / CITY_ID / 'requests'}")


if __name__ == "__main__":
    main()
