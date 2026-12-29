"""Load Los Angeles's 311 requests from data.lacity.org into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/los_angeles.py

The city has two 311 systems, with different column names. The new one's requests go to the
table requests and the old one's to old_requests. --system picks new, old or both (the default).

Each dataset keeps its own bookmark. The first run loads every request made since --since
(two years ago unless said), month by month. Later runs load the rows that changed since the
last run. The city starts a new dataset each year, and it has to be added to NEW below. For a
trial that leaves the real load alone:

    uv run python ingestion/los_angeles.py --since 2026-12-01 --system new \\
        --pipeline los_angeles_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
import csv
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

import dlt
from dlt.sources.helpers import requests
from pyarrow import parquet
from requests.exceptions import ContentDecodingError

CITY_ID = "los_angeles"
URL = "https://data.lacity.org/resource/{}.json"
# Rows in a page. The new system's month windows go fastest in big pages. Changes are asked for
# in small ones: over a long gap a page of 50,000 took 38 s, against 2 to 3 s for 10,000 once
# under way. The old system's first load uses small ones too, as a page of 50,000 timed out.
PAGE_SIZE = 50_000
CHANGES_PAGE_SIZE = 10_000
OLD_PAGE_SIZE = 10_000
# Read the last day again, in case the city publishes a change late. Its servers can also be a
# version apart, so two identical requests may not answer the same.
OVERLAP_SECONDS = 24 * 60 * 60
ROW_ID = ":id"  # the city's own id for a row

# The city's department column can name a person: a councilmember after a council office, or
# whoever was typed there. So only a spelling that la_departments.csv lists is saved.
SEED = Path(__file__).resolve().parents[1] / "transform" / "seeds" / "la_departments.csv"
with SEED.open(newline="", encoding="utf-8") as seed_file:
    DEPARTMENTS = frozenset(row["spelling"] for row in csv.DictReader(seed_file))
UNLISTED = "Unlisted"  # saved for any other value, so the build can still warn about new ones
# What DuckDB's trim takes off in the staging model: Unicode's space separators, and no tabs or
# line breaks.
SPACES = "".join(map(chr, (0x20, 0xA0, 0x1680, *range(0x2000, 0x200B), 0x202F, 0x205F, 0x3000)))


def unreadable(response, error) -> bool:
    """True for a reply that came through without a list of rows: cut off, garbled, not JSON,
    some other JSON, or a success status other than 200 (a 202 says the city is still working on
    it). It is asked for again, as after a 503.
    """
    if isinstance(error, ContentDecodingError):
        return True
    if response is None or not response.ok:  # an error status has its own rules
        return False
    if response.status_code != 200:
        return True
    try:
        return not isinstance(response.json(), list)
    except ValueError:
        return True


# The city's server is slow and sometimes answers 503 for a while. So each request gets three
# minutes and up to eight tries, waiting 5, 10, 20, 40, 80, 120 and 120 seconds between them.
CLIENT = requests.Client(
    request_timeout=180,
    request_max_attempts=8,
    request_backoff_factor=5,
    request_max_retry_delay=120,
    retry_condition=unreadable,
)


class System(NamedTuple):
    """One of the city's 311 systems. Each has its own datasets, column names and table."""

    table: str  # where its requests are saved
    datasets: dict[str, int]  # dataset id -> the newest year of requests in it
    columns: dict[str, str]  # the city's column -> the name it is saved under
    number: str  # the city's column for the request number
    made: str  # the city's column for when a request was made
    changed: str  # the city's column for when a row last changed
    department: str  # the name the department is saved under


NEW = System(
    table="requests",
    datasets={"2cy6-i7zn": 2026, "73a2-6ar5": 2025},
    # Only these columns are pulled: no names, free text or street addresses. The department can
    # still name a person, so department_only cuts it down before it is saved.
    columns={
        "casenumber": "casenumber",
        "status": "status",
        "type": "type",
        "department_name__c": "department_name",
        "locator_council_district": "council_district",
        "locator_sr_neigborhood_council_1": "neighborhood_council",  # the city's spelling
        "createddate": "createddate",
        "closeddate": "closeddate",
        "systemmodstamp": "systemmodstamp",
        "geolocation__latitude__s": "latitude",
        "geolocation__longitude__s": "longitude",
    },
    number="casenumber",
    made="createddate",
    changed="systemmodstamp",
    department="department_name",
)
# The system before it. Its columns have other names, which are kept as they are.
OLD = System(
    table="old_requests",
    datasets={"h73f-gn57": 2025, "b7dx-7gc3": 2024},
    columns={
        name: name
        for name in (
            "srnumber", "status", "requesttype", "owner", "ncname", "cd",
            "createddate", "closeddate", "updateddate", "latitude", "longitude",
        )
    },
    number="srnumber",
    made="createddate",
    changed="updateddate",
    department="owner",
)
SYSTEMS = {"new": NEW, "old": OLD}

# Saved names, from both systems. Times arrive as Pacific with no time zone.
TIMES = ("createddate", "closeddate", "systemmodstamp", "updateddate")
POINT = ("latitude", "longitude")


def column_hints(system: System) -> dict:
    """What dlt is told about each column of a system's table. Without a type, dlt leaves out a
    column that has no value. Each column needs its own dict.
    """
    hints = {}
    for name in (*system.columns.values(), "source_dataset"):
        if name in TIMES:
            hints[name] = {"data_type": "timestamp", "timezone": False}
        elif name in POINT:
            hints[name] = {"data_type": "double"}
        else:
            hints[name] = {"data_type": "text"}
    return hints


def department_only(value: str | None) -> str | None:
    """The department in the city's value, cut as stg_los_angeles__requests cuts it: what comes
    before " - " or a tab, without outer spaces. A value that isn't in la_departments.csv comes
    back as Unlisted, and an empty one stays empty.
    """
    if value is None:
        return None
    spelling = value.replace("\t", " - ").split(" - ")[0].strip(SPACES)
    return spelling if not spelling or spelling in DEPARTMENTS else UNLISTED


def clean_row(row: dict, system: System, dataset: str) -> dict:
    """Keep only our columns, under our names. Cut the department down to its listed spelling,
    parse times and round the point to about 100 m.
    """
    kept = {name: row.get(column) for column, name in system.columns.items()}
    kept[system.department] = department_only(kept[system.department])
    for name in TIMES:
        if name in kept:  # each system has its own column for changes
            kept[name] = datetime.fromisoformat(kept[name]) if kept[name] else None
    for name in POINT:
        kept[name] = None if kept[name] in (None, "") else round(float(kept[name]), 3)
    kept["source_dataset"] = dataset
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


def warn_if_no_dataset_covers(year: int) -> None:
    """The city starts a new dataset each January, and it has to be added here by hand."""
    listed = max(newest for system in SYSTEMS.values() for newest in system.datasets.values())
    if year > listed:
        # GitHub Actions shows a line starting like this as a warning on the run.
        print(
            f"::warning::A new Los Angeles dataset has to be added for {year}: none listed in "
            f"ingestion/los_angeles.py goes past {listed}, so later requests aren't loaded."
        )


def made_between(system: System, start: date, end: date) -> str:
    return f"{system.made} >= '{start}T00:00:00' AND {system.made} < '{end}T00:00:00'"


def changed_since(system: System, bookmark: str | datetime, since: date) -> str:
    # dlt can hand the bookmark back with a space; the city only accepts the T form.
    when = datetime.fromisoformat(str(bookmark))
    return (
        f"{system.changed} >= '{when:%Y-%m-%dT%H:%M:%S}' "
        f"AND {system.made} >= '{since}T00:00:00'"
    )


def after(keys: tuple[str, ...], row: dict) -> str:
    """SoQL for the rows that sort after this one, by each key in turn."""
    key, *rest = keys
    later = f"{key} > '{row[key]}'"
    if not rest:
        return later
    return f"({later} OR ({key} = '{row[key]}' AND {after(rest, row)}))"


def fetch(dataset: str, params: dict) -> list[dict]:
    """One page from the city."""
    response = CLIENT.get(URL.format(dataset), params=params)
    response.raise_for_status()
    rows = response.json()  # fails here if the reply stayed cut off or not JSON
    # The last try's reply is handed over as it is. Taking one with no list for an empty page
    # would skip those requests and still call the load a success.
    if response.status_code != 200 or not isinstance(rows, list):
        # GitHub Actions logs are public, so the message shows nothing of the reply.
        raise RuntimeError(
            f"The city sent no list of rows: HTTP {response.status_code}, "
            f"{response.headers.get('Content-Type', 'no content type')}"
        )
    return rows


def pages(
    dataset: str, system: System, where: str, time_column: str, size: int
) -> Iterator[list[dict]]:
    """Every row that matches, ordered by (time_column, request number, row id).

    Each page starts after the last row read. Counting rows with $offset times out on this
    city, and would skip rows that move in the middle of a load. The row id only settles a
    tie on the other two, and isn't saved. Sorting by it alone would be simpler, but pages
    sorted that way took over three minutes on some date ranges.
    """
    order = (time_column, system.number, ROW_ID)
    params = {
        "$select": ",".join((ROW_ID, *system.columns)),
        "$where": where,
        "$order": ", ".join(order),
        "$limit": size,
    }
    while True:
        rows = fetch(dataset, params)
        if rows:
            yield rows
        if len(rows) < size:
            return
        params = params | {"$where": f"({where}) AND {after(order, rows[-1])}"}


def dataset_resource(system: System, dataset: str, since: date, until: date):
    """One dataset's requests. It keeps its own bookmark and writes its system's table."""

    @dlt.resource(
        name=f"{system.table}_{dataset.replace('-', '_')}",
        table_name=system.table,
        write_disposition="append",
        columns=column_hints(system),
    )
    def rows(
        updated=dlt.sources.incremental(
            system.columns[system.changed],
            lag=OVERLAP_SECONDS,
            on_cursor_value_missing="include",
        ),
    ):
        if updated.start_value is None:  # first load
            size = OLD_PAGE_SIZE if system is OLD else PAGE_SIZE
            queries = [
                (made_between(system, start, end), system.made)
                for start, end in month_windows(since, until)
            ]
        else:
            size = CHANGES_PAGE_SIZE
            queries = [(changed_since(system, updated.start_value, since), system.changed)]
        for where, time_column in queries:
            for page in pages(dataset, system, where, time_column, size):
                yield [clean_row(row, system, dataset) for row in page]

    return rows()


def request_rows(load_info) -> int:
    """The requests in the files one run wrote. `load_info` is what pipeline.run() returned:
    None when it had nothing to load.
    """
    if load_info is None:
        return 0
    jobs = [job for packages in load_info.metrics.values() for package in packages
            for job in package["job_metrics"].values()]
    tables = {system.table for system in SYSTEMS.values()}
    return sum(parquet.read_metadata(Path.from_uri(job.remote_url)).num_rows
               for job in jobs if job.table_name in tables)


def main(today: date | None = None) -> None:
    today = today or datetime.now(ZoneInfo("America/Los_Angeles")).date()

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", type=date.fromisoformat, default=two_years_before(today),
                        help="oldest day to load (default: two years ago)")
    parser.add_argument("--pipeline", default=CITY_ID, help="dlt pipeline name")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--state-dir", type=Path, default=Path("data/state"))
    parser.add_argument("--system", choices=("new", "old", "both"), default="both",
                        help="which of the city's 311 systems to load (default: both)")
    args = parser.parse_args()
    warn_if_no_dataset_covers(today.year)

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
    if waiting:  # said at once, as the rest of the run may fail or be stopped
        print(f"{waiting} rows left by an earlier run were loaded first", flush=True)

    chosen = [system for name, system in SYSTEMS.items() if args.system in (name, "both")]
    for system in chosen:
        loaded = 0
        for dataset in system.datasets:
            # One run per dataset, so a load that fails part way keeps the datasets before it.
            pipeline.run(
                dataset_resource(system, dataset, args.since, today + timedelta(days=1)),
                loader_file_format="parquet",
            )
            loaded += pipeline.last_trace.last_normalize_info.row_counts.get(system.table, 0)
        print(f"{loaded} rows loaded into {args.raw_dir / CITY_ID / system.table}", flush=True)


if __name__ == "__main__":
    main()
