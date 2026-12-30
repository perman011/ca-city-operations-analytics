"""Tests for the weather loader. No network: a stand-in answers for Open-Meteo."""

import contextlib
import io
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import duckdb
from fsspec.implementations.local import LocalFileSystem

from ingestion import weather

DATA = Path(__file__).resolve().parents[2] / "data"

# What the stand-in has for each point that may be asked for: the highs, the lows and the rain
# of the first three days asked for. They come round again for a longer range.
READINGS = {
    (34.05, -118.24): ([17.0, 20.7, 20.9], [5.7, 5.2, 5.6], [0.0, 0.0, 1.2]),  # Los Angeles
    (37.77, -122.42): ([13.1, 12.4, 14.0], [8.3, 7.9, 9.2], [4.5, 0.2, 0.0]),  # San Francisco
    (38.58, -121.49): ([11.6, 10.8, 12.5], [3.4, 2.1, 4.8], [6.1, 0.0, 0.3]),  # Sacramento
    (33.77, -118.19): ([18.2, 19.5, 19.9], [8.1, 7.4, 7.7], [0.0, 0.1, 0.0]),  # Long Beach
    (41.88, -87.63): ([1.4, -2.3, 0.8], [-6.2, -9.1, -5.0], [0.0, 2.4, 0.6]),  # Chicago
    (40.71, -74.01): ([6.1, 3.9, 4.4], [-0.6, -1.8, -2.7], [3.3, 0.0, 0.0]),  # New York
}
# Every city there is weather for, in the order saved() gives them.
CITIES = ("chicago", "long_beach", "los_angeles", "new_york", "sacramento", "san_francisco")


class Clock(datetime):
    """Stands in for the loader's datetime, so a test decides what time it is."""

    instant = datetime(2026, 12, 28, 20, 0, tzinfo=timezone.utc)  # noon on the 28th in California

    @classmethod
    def now(cls, tz=None):
        # With no time zone, answer as the nightly machine would, which runs on UTC.
        return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)


class FakeApi:
    """Answers for the point and days asked for, sends only the values asked for, and takes notes."""

    def __init__(self):
        self.readings = dict(READINGS)
        self.sends = {}  # point: what it sends of the days asked for, when a test breaks a reply
        self.asked = []

    def get(self, url, params, timeout):
        self.asked.append((url, params))
        point = params["latitude"], params["longitude"]
        first, last = date.fromisoformat(params["start_date"]), date.fromisoformat(params["end_date"])
        days = [str(first + timedelta(days=n)) for n in range((last - first).days + 1)]
        days = self.sends.get(point, lambda asked: asked)(days)
        highs, lows, rain = (
            [series[n % len(series)] for n in range(len(days))] for series in self.readings[point]
        )
        values = {"temperature_2m_max": highs, "temperature_2m_min": lows, "precipitation_sum": rain}
        units = {"temperature_2m_max": "°C", "temperature_2m_min": "°C", "precipitation_sum": "mm"}
        names = params["daily"].split(",")
        reply = {
            # The API answers with the nearest point on its grid, not the one asked for.
            "latitude": params["latitude"] + 0.0098,
            "longitude": params["longitude"] + 0.0025,
            "generationtime_ms": 0.11,
            "utc_offset_seconds": -28800,
            "timezone": params["timezone"],
            "timezone_abbreviation": "GMT-8",
            "elevation": 87.0,
            "daily_units": {"time": "iso8601"} | {name: units[name] for name in names},
            "daily": {"time": days} | {name: values[name] for name in names},
        }
        return mock.Mock(**{"json.return_value": reply})


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.api = FakeApi()
        for patch in (
            mock.patch.object(weather.requests, "get", self.api.get),
            mock.patch.object(weather, "datetime", Clock),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def load(self, *options):
        """Run the loader as the command line would."""
        self.api.asked.clear()
        argv = ["weather.py", "--pipeline", "weather_test", "--raw-dir", str(self.folder / "raw"),
                "--state-dir", str(self.folder / "state"), *options]
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()):
            weather.main()

    def asked_dates(self):
        return [(params["start_date"], params["end_date"]) for _, params in self.api.asked]

    def raw_files(self):
        return f"read_parquet('{self.folder}/raw/weather/daily/*.parquet', union_by_name=true)"

    def saved(self):
        if not list(self.folder.glob("raw/weather/daily/*.parquet")):
            return []
        columns = "city_id, date, temperature_max_c, temperature_min_c, precipitation_mm"
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by city_id, date").fetchall()

    def types(self):
        described = duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()
        return {name: kind for name, kind, *_ in described}

    def test_asks_for_each_city_s_point_in_its_own_time_zone_up_to_yesterday(self):
        self.load("--since", "2026-12-25")

        points = [
            (34.05, -118.24, "America/Los_Angeles"),
            (37.77, -122.42, "America/Los_Angeles"),
            (38.58, -121.49, "America/Los_Angeles"),
            (33.77, -118.19, "America/Los_Angeles"),
            (41.88, -87.63, "America/Chicago"),
            (40.71, -74.01, "America/New_York"),
        ]
        self.assertCountEqual(
            self.api.asked,
            [
                (
                    "https://archive-api.open-meteo.com/v1/archive",
                    {
                        "latitude": latitude,
                        "longitude": longitude,
                        "start_date": "2026-12-25",
                        "end_date": "2026-12-27",
                        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
                        "timezone": time_zone,
                    },
                )
                for latitude, longitude, time_zone in points
            ],
        )

    def test_each_city_is_asked_up_to_its_own_yesterday(self):
        california = [(34.05, -118.24), (37.77, -122.42), (38.58, -121.49), (33.77, -118.19)]
        chicago, new_york = (41.88, -87.63), (40.71, -74.01)
        for label, instant, chicago_ends, new_york_ends in (
            # 21:30 on the 27th in California, 23:30 in Chicago, 00:30 on the 28th in New York.
            ("New York has started the 28th", datetime(2026, 12, 28, 5, 30, tzinfo=timezone.utc),
             "2026-12-26", "2026-12-27"),
            # 22:30 on the 27th in California, 00:30 on the 28th in Chicago.
            ("so has Chicago", datetime(2026, 12, 28, 6, 30, tzinfo=timezone.utc),
             "2026-12-27", "2026-12-27"),
        ):
            with self.subTest(label), mock.patch.object(Clock, "instant", instant):
                self.load("--since", "2026-12-25")

                ends = {
                    (params["latitude"], params["longitude"]): params["end_date"]
                    for _, params in self.api.asked
                }
                self.assertEqual(
                    ends,
                    dict.fromkeys(california, "2026-12-26")
                    | {chicago: chicago_ends, new_york: new_york_ends},
                )

    def test_by_default_asks_from_two_years_before_today_in_california(self):
        # 19:00 on December 27 in California, already the 28th in UTC.
        with mock.patch.object(Clock, "instant", datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc)):
            self.load()

        self.assertEqual(self.asked_dates(), [("2024-12-27", "2026-12-26")] * 6)

    def test_the_default_on_a_leap_day_starts_on_february_28(self):
        with mock.patch.object(Clock, "instant", datetime(2028, 2, 29, 20, 0, tzinfo=timezone.utc)):
            self.load()

        self.assertEqual(self.asked_dates(), [("2026-02-28", "2028-02-28")] * 6)

    def test_since_must_be_before_today_in_california(self):
        # 19:00 on December 27 in California, already the 28th in UTC.
        with mock.patch.object(Clock, "instant", datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc)):
            for since in ("2026-12-27", "2026-12-28"):  # today in California, and later
                errors = io.StringIO()
                with self.subTest(since), contextlib.redirect_stderr(errors):
                    with self.assertRaises(SystemExit) as stopped:
                        self.load("--since", since)
                    self.assertEqual(stopped.exception.code, 2)
                    self.assertIn("--since must be before today (Pacific)", errors.getvalue())
                    self.assertEqual(self.api.asked, [])

            self.load("--since", "2026-12-26")  # yesterday, the latest day that can be asked for

        self.assertEqual(self.asked_dates(), [("2026-12-26", "2026-12-26")] * 6)

    def test_saves_a_row_for_every_city_and_day_with_only_these_columns(self):
        self.load("--since", "2026-12-25")

        first, second, third = date(2026, 12, 25), date(2026, 12, 26), date(2026, 12, 27)
        self.assertEqual(
            self.saved(),
            [
                ("chicago", first, 1.4, -6.2, 0.0),
                ("chicago", second, -2.3, -9.1, 2.4),
                ("chicago", third, 0.8, -5.0, 0.6),
                ("long_beach", first, 18.2, 8.1, 0.0),
                ("long_beach", second, 19.5, 7.4, 0.1),
                ("long_beach", third, 19.9, 7.7, 0.0),
                ("los_angeles", first, 17.0, 5.7, 0.0),
                ("los_angeles", second, 20.7, 5.2, 0.0),
                ("los_angeles", third, 20.9, 5.6, 1.2),
                ("new_york", first, 6.1, -0.6, 3.3),
                ("new_york", second, 3.9, -1.8, 0.0),
                ("new_york", third, 4.4, -2.7, 0.0),
                ("sacramento", first, 11.6, 3.4, 6.1),
                ("sacramento", second, 10.8, 2.1, 0.0),
                ("sacramento", third, 12.5, 4.8, 0.3),
                ("san_francisco", first, 13.1, 8.3, 4.5),
                ("san_francisco", second, 12.4, 7.9, 0.2),
                ("san_francisco", third, 14.0, 9.2, 0.0),
            ],
        )
        # The five columns, plus the two dlt adds to every table.
        self.assertEqual(
            self.types(),
            {
                "city_id": "VARCHAR",
                "date": "DATE",
                "temperature_max_c": "DOUBLE",
                "temperature_min_c": "DOUBLE",
                "precipitation_mm": "DOUBLE",
                "_dlt_load_id": "VARCHAR",
                "_dlt_id": "VARCHAR",
            },
        )

    def test_a_value_the_api_does_not_have_yet_stays_empty(self):
        # No rain figure at all, and nothing for the last two days.
        for point in self.api.readings:
            self.api.readings[point] = ([17.0, None, None], [5.7, None, None], [None, None, None])

        self.load("--since", "2026-12-25")

        # A column with no value at all is still there, as a number.
        self.assertEqual(self.types().get("precipitation_mm"), "DOUBLE")
        self.assertEqual(
            self.saved(),
            [
                row
                for city in CITIES
                for row in (
                    (city, date(2026, 12, 25), 17.0, 5.7, None),
                    (city, date(2026, 12, 26), None, None, None),
                    (city, date(2026, 12, 27), None, None, None),
                )
            ],
        )

    def test_a_second_run_replaces_the_data_instead_of_adding_to_it(self):
        self.load("--since", "2026-12-25")
        # The API has since revised what it said.
        for point in self.api.readings:
            self.api.readings[point] = ([1.0, 2.0, 3.0], [-1.0, -2.0, -3.0], [10.0, 11.0, 12.0])

        self.load("--since", "2026-12-25")

        self.assertEqual(
            self.saved(),
            [
                row
                for city in CITIES
                for row in (
                    (city, date(2026, 12, 25), 1.0, -1.0, 10.0),
                    (city, date(2026, 12, 26), 2.0, -2.0, 11.0),
                    (city, date(2026, 12, 27), 3.0, -3.0, 12.0),
                )
            ],
        )

    def test_a_reply_without_every_day_asked_for_stops_the_run_and_keeps_what_was_saved(self):
        self.load("--since", "2026-12-25")
        before = self.saved()
        self.assertEqual(len(before), 18)

        for label, sends in (
            ("only the first day", lambda days: days[:1]),
            ("no days", lambda days: []),
            ("as many days, but not those asked for",
             lambda days: ["2026-12-22", "2026-12-23", "2026-12-24"]),
        ):
            with self.subTest(label):
                self.api.sends[38.58, -121.49] = sends  # Sacramento only
                with self.assertRaisesRegex(Exception, "sacramento"):
                    self.load("--since", "2026-12-25")
                self.assertEqual(self.saved(), before)

    def test_a_run_after_a_failed_write_saves_only_what_it_downloaded_itself(self):
        def every_value(number):
            for point in self.api.readings:
                self.api.readings[point] = ([number] * 3, [number] * 3, [number] * 3)

        self.load("--since", "2026-12-25")
        every_value(1.0)
        with mock.patch.object(LocalFileSystem, "put_file", side_effect=OSError("disk full")):
            with self.assertLogs("dlt", "WARNING"), self.assertRaisesRegex(Exception, "disk full"):
                self.load("--since", "2026-12-25")
        every_value(2.0)

        self.load("--since", "2026-12-25")

        self.assertEqual(len(self.api.asked), 6)  # it asked again for all six cities
        self.assertEqual(
            self.saved(),
            [
                (city, date(2026, 12, day), 2.0, 2.0, 2.0)
                for city in CITIES
                for day in (25, 26, 27)
            ],
        )


if __name__ == "__main__":
    unittest.main()
