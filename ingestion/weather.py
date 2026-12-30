"""Load daily weather for one point in each city from Open-Meteo into Parquet files (bronze).

Run from the project root, so dlt reads .dlt/config.toml:

    uv run python ingestion/weather.py

Every run asks for the whole range again, up to each city's own yesterday, and replaces the
files. For a trial that leaves the real load alone:

    uv run python ingestion/weather.py --since 2026-12-01 \\
        --pipeline weather_trial --raw-dir data/trial/raw --state-dir data/trial/state
"""

import argparse
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
from dlt.sources.helpers import requests

URL = "https://archive-api.open-meteo.com/v1/archive"
PACIFIC = "America/Los_Angeles"
# One point per city: latitude, longitude and time zone. A city's days are its own.
POINTS = {
    "los_angeles": (34.05, -118.24, PACIFIC),
    "san_francisco": (37.77, -122.42, PACIFIC),
    "sacramento": (38.58, -121.49, PACIFIC),
    "long_beach": (33.77, -118.19, PACIFIC),
    "chicago": (41.88, -87.63, "America/Chicago"),
    "new_york": (40.71, -74.01, "America/New_York"),
}
# What the API calls each daily value, and what we call it.
VALUES = {
    "temperature_2m_max": "temperature_max_c",
    "temperature_2m_min": "temperature_min_c",
    "precipitation_sum": "precipitation_mm",
}
# Without a type, dlt leaves out a column that has no value yet. Each column needs its own dict.
HINTS = {"city_id": {"data_type": "text"}, "date": {"data_type": "date"}}
HINTS |= {column: {"data_type": "double"} for column in VALUES.values()}


def two_years_before(day: date) -> date:
    """The same day two years earlier. February 29 becomes February 28."""
    try:
        return day.replace(year=day.year - 2)
    except ValueError:
        return day.replace(year=day.year - 2, day=28)


def days_between(first: date, last: date) -> list[str]:
    """Every day from first to last, both included, written as the API writes them."""
    return [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]


def fetch(params: dict) -> dict:
    """One point's reply. dlt's requests helper retries busy or broken replies."""
    response = requests.get(URL, params=params, timeout=180)
    response.raise_for_status()
    return response.json()


@dlt.resource(name="daily", write_disposition="replace", columns=HINTS)
def daily_weather(since: date, now: datetime):
    """One row per city and day. The reply holds one list per value, all in day order."""
    for city_id, (latitude, longitude, time_zone) in POINTS.items():
        # The last day that has ended where the city is.
        last_day = now.astimezone(ZoneInfo(time_zone)).date() - timedelta(days=1)
        asked = days_between(since, last_day)
        daily = fetch(
            {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": since.isoformat(),
                "end_date": last_day.isoformat(),
                "daily": ",".join(VALUES),
                "timezone": time_zone,
            }
        )["daily"]
        # These rows replace the saved ones, so a reply with days missing must not get through.
        if daily["time"] != asked:
            raise ValueError(
                f"{city_id}: the reply does not hold every day from {since} to {last_day} "
                f"(days asked: {len(asked)}, days sent: {len(daily['time'])})"
            )
        days = zip(daily["time"], *(daily[name] for name in VALUES), strict=True)
        yield [
            {"city_id": city_id, "date": date.fromisoformat(day), **dict(zip(VALUES.values(), values))}
            for day, *values in days
        ]


def main() -> None:
    # --since and its default go by California's date, which is never ahead of the other cities'.
    now = datetime.now(ZoneInfo(PACIFIC))
    today = now.date()

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", type=date.fromisoformat, default=two_years_before(today),
                        help="oldest day to load (default: two years ago)")
    parser.add_argument("--pipeline", default="weather", help="dlt pipeline name")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--state-dir", type=Path, default=Path("data/state"))
    args = parser.parse_args()
    if args.since >= today:
        parser.error("--since must be before today (Pacific)")

    pipeline = dlt.pipeline(
        pipeline_name=args.pipeline,
        pipelines_dir=str(args.state_dir.resolve()),
        destination=dlt.destinations.filesystem(bucket_url=str(args.raw_dir.resolve())),
        dataset_name="weather",
    )
    # A write that failed leaves its package behind, and run() would load that one instead of
    # downloading again.
    pipeline.abort_packages()
    pipeline.run(
        daily_weather(args.since, now),
        loader_file_format="parquet",
    )
    rows = pipeline.last_trace.last_normalize_info.row_counts.get("daily", 0)
    print(f"{rows} rows loaded into {args.raw_dir / 'weather' / 'daily'}")


if __name__ == "__main__":
    main()
