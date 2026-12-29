"""Load Sacramento's 311 requests from the city's ArcGIS layer into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/sacramento.py

The first run loads every request made since --since (two years ago unless said). Later
runs load the ones that changed or were closed since the last run. For a trial that leaves
the real load alone:

    uv run python ingestion/sacramento.py --since 2026-12-01 \\
        --pipeline sacramento_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import dlt
from dlt.sources.helpers import requests
from pyarrow import parquet

CITY_ID = "sacramento"
URL = (
    "https://services5.arcgis.com/54falWtcpty3V47Z/arcgis/rest/services/"
    "SalesForce311_View/FeatureServer/0/query"
)
PACIFIC = ZoneInfo("America/Los_Angeles")
# resultType=standard lets a page hold up to 16,000 rows instead of 2,000.
PAGE_SIZE = 16_000
# Read the last day again, in case the city publishes a change late.
OVERLAP_SECONDS = 24 * 60 * 60
# The seconds to wait before each new try, after an error that may pass.
WAITS = (5, 10, 20, 40)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Only these columns are pulled: no names, free text or street addresses.
# The city's name for each one, and the name it is saved under.
NAMES = {
    "ReferenceNumber": "reference_number",
    "DateCreated": "date_created",
    "DateClosed": "date_closed",
    "DateUpdated": "date_updated",
    "PublicStatus": "public_status",
    "CategoryName": "category_name",
    "CouncilDistrictNumber": "council_district_number",
    "Neighborhood": "neighborhood",
}
TIME_FIELDS = ("DateCreated", "DateClosed", "DateUpdated")
# OBJECTID is the layer's own number, used to page. It isn't saved.
FIELDS = ("OBJECTID", *NAMES)

# Without a type, dlt leaves out a column that has no value. Each column needs its own dict.
HINTS = {name: {"data_type": "text"} for name in NAMES.values()}
for field in TIME_FIELDS:
    HINTS[NAMES[field]] = {"data_type": "timestamp", "timezone": True}
for name in ("latitude", "longitude"):
    HINTS[name] = {"data_type": "double"}


def clean_row(feature: dict) -> dict:
    """Name the columns, parse the times and round the point to about 100 m."""
    attributes = feature["attributes"]
    kept = {name: attributes[field] for field, name in NAMES.items()}
    for field in TIME_FIELDS:
        value = attributes[field]  # milliseconds since 1970, in UTC
        kept[NAMES[field]] = None if value is None else EPOCH + timedelta(milliseconds=value)
    point = feature.get("geometry") or {}  # a row without a point has no geometry
    for name, axis in (("latitude", "y"), ("longitude", "x")):
        value = point.get(axis)
        kept[name] = None if value is None else round(float(value), 3)
    return kept


def two_years_before(day: date) -> date:
    """The same day two years earlier. February 29 becomes February 28."""
    try:
        return day.replace(year=day.year - 2)
    except ValueError:
        return day.replace(year=day.year - 2, day=28)


def utc_literal(moment: datetime) -> str:
    """A time the way the city's where clause wants it: in UTC, with no zone."""
    return f"TIMESTAMP '{moment.astimezone(timezone.utc):%Y-%m-%d %H:%M:%S}'"


def made_since(day: date) -> str:
    """Requests made from the day's Pacific midnight on."""
    return f"DateCreated >= {utc_literal(datetime.combine(day, time(), tzinfo=PACIFIC))}"


def changed_since(bookmark: str | datetime, since: date) -> str:
    """Requests changed or closed from the bookmark on, and made since the day.

    A close doesn't always move DateUpdated, so DateClosed is asked for too.
    """
    moment = utc_literal(datetime.fromisoformat(str(bookmark)))
    return f"(DateUpdated >= {moment} OR DateClosed >= {moment}) AND {made_since(since)}"


def ask(params: dict) -> tuple[dict, str]:
    """One reply from the city, and its HTTP status and content type. dlt's requests helper
    retries busy or broken replies.
    """
    response = requests.get(URL, params=params, timeout=180)
    response.raise_for_status()
    content_type = response.headers.get("Content-Type", "no content type")
    return response.json(), f"HTTP {response.status_code}, {content_type}"


def may_pass(reply: dict) -> bool:
    """True for an error that goes away by itself: too many requests (429) or a 5xx.

    The city sends these inside an HTTP 200 reply, where dlt's helper doesn't look.
    """
    error = reply.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    return isinstance(code, int) and (code == 429 or 500 <= code <= 599)


def fetch(where: str) -> list[dict]:
    """One page from the city, asked again after a wait while its error may pass."""
    params = {
        "f": "json",
        "where": where,
        "outFields": ",".join(FIELDS),
        "orderByFields": "OBJECTID",
        "resultRecordCount": PAGE_SIZE,
        "resultType": "standard",
        "returnGeometry": "true",
        "outSR": 4326,  # latitude and longitude, not metres
    }
    reply, came_as = ask(params)
    for wait in WAITS:
        if not may_pass(reply):
            break
        sleep(wait)
        reply, came_as = ask(params)
    # The city sends its errors with HTTP 200, and taking one for an empty page would end
    # the load early and call it a success.
    if "error" in reply or not isinstance(reply.get("features"), list):
        # GitHub Actions logs are public, so the message shows nothing of the reply.
        raise RuntimeError(f"The city sent no list of features: {came_as}")
    return reply["features"]


def pages(where: str) -> Iterator[list[dict]]:
    """Every row that matches, by OBJECTID, until a page comes back empty.

    Each page starts after the last row read. Counting rows instead would skip some
    when a row changes in the middle of a load.
    """
    condition = where
    while True:
        features = fetch(condition)
        if not features:
            return
        yield features
        condition = f"({where}) AND OBJECTID > {features[-1]['attributes']['OBJECTID']}"


@dlt.resource(name="requests", write_disposition="append", columns=HINTS)
def service_requests(
    since: date,
    updated=dlt.sources.incremental(
        "date_updated", lag=OVERLAP_SECONDS, on_cursor_value_missing="include"
    ),
):
    if updated.start_value is None:  # first load
        where = made_since(since)
    else:
        where = changed_since(updated.start_value, since)

    # Left alone, dlt drops every row whose date_updated is older than the bookmark, and
    # so the rows the city sent because they were closed since. The where clause has
    # already picked the rows: advance() switches that filter off. The bookmark then has
    # to be moved by hand, from where it is stored (without the 24 h taken off).
    newest = updated.get_state()["last_value"]
    updated.advance(None)
    for page in pages(where):
        rows = [clean_row(feature) for feature in page]
        times = [newest, *(row["date_updated"] for row in rows)]
        newest = max(filter(None, times), default=None)
        yield rows
    updated.advance(newest)


def request_rows(load_info) -> int:
    """The requests in the files one run wrote. `load_info` is what pipeline.run() returned:
    None when it had nothing to load.
    """
    if load_info is None:
        return 0
    jobs = [job for packages in load_info.metrics.values() for package in packages
            for job in package["job_metrics"].values()]
    return sum(parquet.read_metadata(Path.from_uri(job.remote_url)).num_rows
               for job in jobs if job.table_name == "requests")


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
    pipeline = dlt.pipeline(
        pipeline_name=args.pipeline,
        pipelines_dir=str(args.state_dir.resolve()),
        destination=dlt.destinations.filesystem(bucket_url=str(args.raw_dir.resolve())),
        dataset_name=CITY_ID,
    )
    # A run that stopped part way leaves its rows waiting, and dlt would load only those
    # and never ask for this run's. So load them first: files are only added to, and
    # nothing is lost. With nothing waiting, this does nothing.
    waiting = request_rows(pipeline.run(loader_file_format="parquet"))
    pipeline.run(service_requests(args.since), loader_file_format="parquet")
    rows = pipeline.last_trace.last_normalize_info.row_counts.get("requests", 0)
    left_over = f", plus {waiting} an earlier run had left waiting" if waiting else ""
    print(f"{rows} rows loaded into {args.raw_dir / CITY_ID / 'requests'}{left_over}")


if __name__ == "__main__":
    main()
