"""Tests for the Long Beach loader. No network: a stand-in answers for the city."""

import contextlib
import io
import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock

import dlt
import duckdb
from dlt.pipeline.exceptions import PipelineStepFailed
from fsspec.implementations.local import LocalFileSystem

from ingestion import long_beach as lb

DATA = Path(__file__).resolve().parents[2] / "data"
CITY = "https://data.longbeach.gov/api/explore/v2.1/catalog/datasets/service-requests"

# Written out here on purpose: these are the only columns that may be asked for, and saved.
ASKED = "casenumber,type,status,createddate,closeddate,citydistrict_c,geolocation"
SAVED = {
    "casenumber": "VARCHAR",
    "type": "VARCHAR",
    "status": "VARCHAR",
    "createddate": "TIMESTAMP WITH TIME ZONE",
    "closeddate": "TIMESTAMP WITH TIME ZONE",
    "citydistrict_c": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
}


def city_row(number, **more):
    """A row as the city sends it, with a column the loader must never ask for."""
    row = {
        "casenumber": number,
        "type": "Graffiti Removal",
        "status": "New",
        "createddate": "2026-12-15T18:30:00+00:00",
        "closeddate": None,
        "citydistrict_c": "CD 7",
        "geolocation": {"lon": -118.19730776, "lat": 33.80927864},
        "address": "1 Example St",
    }
    return row | more


class FakeCity:
    """Answers the count and the export, sends only the columns asked for, and takes notes."""

    def __init__(self):
        self.rows = []
        self.count = None  # what the city says it has, when that isn't the number it sends
        self.tail = ""  # sent after the rows, such as an error message
        self.cut = 0  # characters lost off the end, as when a download breaks off
        self.asked = []

    def get(self, url, params, timeout):
        self.asked.append((url, params))
        if url == f"{CITY}/records":
            n = len(self.rows) if self.count is None else self.count
            return mock.Mock(**{"json.return_value": {"total_count": n, "results": [{"n": n}]}})
        if url == f"{CITY}/exports/jsonl":
            columns = params["select"].split(",")
            rows = ({k: v for k, v in row.items() if k in columns} for row in self.rows)
            body = "".join(f"{json.dumps(row)}\n" for row in rows) + self.tail
            return mock.Mock(content=body[: len(body) - self.cut].encode())
        raise AssertionError(f"The city has nothing at {url}")


class Clock(datetime):
    """Stands in for the loader's datetime: already the 29th in UTC, still the 28th in California."""

    @classmethod
    def now(cls, tz=None):
        instant = datetime(2026, 12, 29, 3, 0, tzinfo=timezone.utc)
        return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)


class Killed(Exception):
    """Stands in for the run being stopped from outside."""


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.city = FakeCity()
        patch = mock.patch.object(lb.requests, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)

    def load(self, since="2026-12-01"):
        """Run the loader as the command line would, always away from the real data."""
        self.city.asked.clear()
        argv = ["long_beach.py", "--pipeline", "long_beach_test",
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state")]
        if since:
            argv += ["--since", since]
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()):
            lb.main()

    def raw_files(self):
        folder = self.folder / "raw" / "long_beach" / "requests"
        return f"read_parquet('{folder}/*.parquet', union_by_name=true)"

    def has_files(self):
        return any(self.folder.glob("raw/long_beach/requests/*.parquet"))

    def saved(self, columns):
        if not self.has_files():
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by all").fetchall()

    def saved_types(self):
        if not self.has_files():
            return {}
        described = duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()
        return {row[0]: row[1] for row in described}

    def assert_saved_columns_and_types(self):
        types = self.saved_types()
        self.assertEqual(set(types), set(SAVED) | {"_dlt_load_id", "_dlt_id"})
        self.assertEqual({column: types[column] for column in SAVED}, SAVED)

    def test_asks_for_the_count_and_then_every_matching_row_with_only_our_columns(self):
        self.city.rows = [city_row("00000001")]

        self.load()

        where = "createddate >= date'2026-12-01T08:00:00Z'"
        self.assertEqual(
            self.city.asked,
            [
                (f"{CITY}/records", {"select": "count(*) as n", "where": where, "limit": 1}),
                (f"{CITY}/exports/jsonl", {"select": ASKED, "where": where}),
            ],
        )

    def test_with_no_since_it_asks_from_two_years_before_today_in_california(self):
        self.city.rows = [city_row("00000001")]

        with mock.patch.object(lb, "datetime", Clock):
            self.load(since=None)

        self.assertEqual(
            [params["where"] for _, params in self.city.asked],
            ["createddate >= date'2024-12-28T08:00:00Z'"] * 2,
        )

    def test_saves_only_the_columns_we_need_with_their_types(self):
        self.city.rows = [city_row("00000001", closeddate="2026-12-16T18:30:00+00:00")]

        self.load()

        self.assert_saved_columns_and_types()

    def test_a_column_with_no_value_anywhere_is_still_saved(self):
        self.city.rows = [
            city_row("00000001", closeddate=None, citydistrict_c=None, geolocation=None)
        ]

        self.load()

        self.assert_saved_columns_and_types()
        self.assertEqual(
            self.saved("closeddate, citydistrict_c, latitude, longitude"),
            [(None, None, None, None)],
        )

    def test_leading_zeros_survive(self):
        self.city.rows = [city_row("00372802")]

        self.load()

        self.assertEqual(self.saved("casenumber"), [("00372802",)])

    def test_points_are_rounded_to_about_100_metres_and_a_missing_one_stays_empty(self):
        self.city.rows = [
            city_row("00000001", geolocation={"lon": -118.18497363914976, "lat": 33.828822432436354}),
            city_row("00000002", geolocation=None),
        ]

        self.load()

        self.assertEqual(
            self.saved("casenumber, latitude, longitude"),
            [("00000001", 33.829, -118.185), ("00000002", None, None)],
        )

    def test_times_keep_their_instant(self):
        self.city.rows = [
            city_row("00000001", createddate="2026-12-01T13:29:44+00:00",
                     closeddate="2026-12-02T07:46:35+00:00"),
        ]

        self.load()

        self.assertEqual(
            self.saved("epoch(createddate), epoch(closeddate)"),
            [(datetime(2026, 12, 1, 13, 29, 44, tzinfo=timezone.utc).timestamp(),
              datetime(2026, 12, 2, 7, 46, 35, tzinfo=timezone.utc).timestamp())],
        )

    def test_a_second_run_replaces_the_first_instead_of_adding_to_it(self):
        self.city.rows = [city_row("00000001"), city_row("00000002")]
        self.load()
        self.city.rows = [city_row("00000002", status="Closed"), city_row("00000003")]

        self.load()

        self.assertEqual(
            self.saved("casenumber, status"),
            [("00000002", "Closed"), ("00000003", "New")],
        )

    def test_more_rows_than_counted_are_fine_because_the_city_keeps_adding_them(self):
        self.city.rows = [city_row("00000001"), city_row("00000002")]
        self.city.count = 1

        self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",), ("00000002",)])

    def test_a_short_export_fails_and_leaves_the_last_load_in_place(self):
        self.city.rows = [city_row("00000001"), city_row("00000002")]
        self.load()

        self.city.rows, self.city.count = [city_row("00000003")], 2
        with self.assertRaisesRegex(RuntimeError, "counted 2 .* sent 1"):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",), ("00000002",)])

        # Nothing from the short one is left waiting to be loaded next time.
        self.city.rows, self.city.count = [city_row("00000004")], None
        self.load()

        self.assertEqual(self.saved("casenumber"), [("00000004",)])

    def test_an_empty_answer_fails_and_leaves_the_last_load_in_place(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        self.city.rows = []
        with self.assertRaisesRegex(RuntimeError, "counted 0 .* sent 0"):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",)])

    def test_a_repeated_line_does_not_hide_a_missing_request(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        self.city.rows, self.city.count = [city_row("00000002"), city_row("00000002")], 2
        with self.assertRaisesRegex(RuntimeError, "counted 2 .* sent 1"):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",)])

    def test_a_line_with_no_casenumber_fails_before_anything_is_saved(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        self.city.rows = [city_row("00000002")]
        for line, count in (
            ('{"error_code": "InternalError"}', 2),  # makes up the lines for a missing request
            ('{"casenumber": null}', 1),
            ('{"casenumber": ""}', 1),
        ):
            with self.subTest(line=line):
                self.city.tail, self.city.count = f"{line}\n", count
                with self.assertRaisesRegex(RuntimeError, "no casenumber"):
                    self.load()
                self.assertEqual(self.saved("casenumber"), [("00000001",)])

    def test_a_cut_off_last_line_fails_and_leaves_the_last_load_in_place(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        # The city has added one since it counted, so the rows before the cut make up the count.
        self.city.rows = [city_row("00000002"), city_row("00000003")]
        self.city.count, self.city.cut = 1, 20
        with self.assertRaises(json.JSONDecodeError):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",)])

    def test_a_run_killed_before_normalize_is_not_loaded_by_the_next_run(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        self.city.rows = [city_row("00000002")]
        with mock.patch.object(dlt.Pipeline, "normalize", side_effect=Killed):
            with self.assertRaises(Killed):
                self.load()

        self.city.rows = [city_row("00000003")]
        self.load()

        self.assertEqual(self.saved("casenumber"), [("00000003",)])

    def test_a_failed_file_write_is_not_loaded_by_the_next_run(self):
        self.city.rows = [city_row("00000001")]
        self.load()

        self.city.rows = [city_row("00000002")]
        full_disk = OSError(28, "No space left on device")
        with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
            # dlt logs each try, which is caught here to keep the test output clean.
            with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                self.load()

        self.city.rows = [city_row("00000003")]
        self.load()

        self.assertEqual(self.saved("casenumber"), [("00000003",)])


class Pieces(unittest.TestCase):
    def test_keeps_only_the_columns_we_need(self):
        cleaned = lb.clean_row(city_row("00000001", description="free text"))

        self.assertEqual(set(cleaned), set(SAVED))

    def test_a_day_starts_at_midnight_in_california_winter_and_summer(self):
        self.assertEqual(
            lb.made_since(date(2024, 12, 28)), "createddate >= date'2024-12-28T08:00:00Z'"
        )
        self.assertEqual(
            lb.made_since(date(2025, 7, 1)), "createddate >= date'2025-07-01T07:00:00Z'"
        )

    def test_two_years_before_a_leap_day(self):
        self.assertEqual(lb.two_years_before(date(2028, 2, 29)), date(2026, 2, 28))

    def test_with_no_options_it_loads_two_years_into_the_real_folders(self):
        # Only reads the options: running the loader like this would write the real data.
        with mock.patch.object(sys, "argv", ["long_beach.py"]):
            args = lb.options(today=date(2026, 12, 28))

        self.assertEqual(
            vars(args),
            {"since": date(2024, 12, 28), "pipeline": "long_beach",
             "raw_dir": Path("data/raw"), "state_dir": Path("data/state")},
        )


if __name__ == "__main__":
    unittest.main()
