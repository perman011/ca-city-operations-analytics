"""Tests for the Chicago loader. No network: a stand-in answers for the city."""

import contextlib
import functools
import io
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

from ingestion import chicago as ch

DATA = Path(__file__).resolve().parents[2] / "data"

# Written out here on purpose: these are the only columns that may be asked for or saved.
ALLOWED = [
    "sr_number", "sr_type", "status", "duplicate", "created_date", "closed_date",
    "last_modified_date", "owner_department", "ward", "community_area", "latitude",
    "longitude", "zip_code", "origin",
]


def city_row(number, made, modified=None, **more):
    """A row as the city sends it: numbers as text, a real true or false, empty columns left out.

    It also carries columns that hold addresses, which must never be asked for or saved.
    """
    row = {
        "sr_number": number,
        "sr_type": "Pothole in Street Complaint",
        "status": "Open",
        "duplicate": False,
        "created_date": made,
        "owner_department": "CDOT - Department of Transportation",
        "ward": "42",
        "community_area": "32",
        "latitude": "41.8781234567",
        "longitude": "-87.6298765432",
        "zip_code": "60602",
        "origin": "Phone Call",
        "street_address": "1 Example St",
        "street_number": "1",
        "street_direction": "N",
        "street_name": "EXAMPLE",
        "street_type": "ST",
        "location": {"latitude": "41.8781234567", "longitude": "-87.6298765432"},
        "x_coordinate": "1175000.1",
        "y_coordinate": "1900000.1",
    }
    if modified:
        row["last_modified_date"] = modified
    return row | more


class FakeCity:
    """Answers by how the question starts, sends only the columns asked for, and takes notes."""

    def __init__(self):
        self.answers = {}
        self.asked = []

    def get(self, url, params, timeout):
        self.asked.append(params)
        columns = params["$select"].split(",")
        rows = next((r for start, r in self.answers.items() if params["$where"].startswith(start)), [])
        rows = [{k: v for k, v in row.items() if k in columns} for row in rows]
        return mock.Mock(**{"json.return_value": rows})


class Killed(Exception):
    """Stands in for the run being stopped from outside."""


def stopped_at(*utc):
    """A clock stopped at this moment in UTC."""

    class Stopped(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(*utc, tzinfo=timezone.utc).astimezone(tz)

    return Stopped


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.city = FakeCity()
        patch = mock.patch.object(ch.requests, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)

    def load(self, since="2026-11-28"):
        """Run the loader as the command line would. Returns what it asked the city."""
        self.city.asked.clear()
        argv = ["chicago.py", "--pipeline", "chicago_test",
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state")]
        if since:
            argv += ["--since", since]
        printed = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(printed):
            ch.main()
        self.printed = printed.getvalue().splitlines()
        return [params["$where"] for params in self.city.asked]

    def raw_files(self):
        folder = self.folder / "raw" / "chicago" / "requests"
        return f"read_parquet('{folder}/*.parquet', union_by_name=true)"

    def saved(self, columns):
        if not list(self.folder.glob("raw/chicago/requests/*.parquet")):
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by all").fetchall()

    def loaded_line(self, rows):
        """What the loader says about the rows of its own run."""
        return f"{rows} rows loaded into {self.folder / 'raw' / 'chicago' / 'requests'}"

    def test_first_load_goes_month_by_month_and_saves_only_what_we_need(self):
        self.city.answers = {
            "created_date >= '2026-11-28": [
                city_row("SR26-00000001", "2026-11-28T10:00:00.000", "2026-11-29T09:00:00.000"),
            ],
            "created_date >= '2026-12-01": [
                city_row("SR26-00000002", "2026-12-15T23:30:00.000", "2026-12-16T08:00:00.000",
                         status="Completed", duplicate=True,
                         closed_date="2026-12-16T08:00:00.000"),
            ],
        }

        asked = self.load()

        self.assertEqual(
            asked[:1],
            ["created_date >= '2026-11-28T00:00:00' AND created_date < '2026-12-01T00:00:00'"],
        )
        self.assertTrue(asked[1].startswith("created_date >= '2026-12-01T00:00:00' AND "))
        self.assertEqual(self.city.asked[0]["$select"], ",".join(ALLOWED))
        self.assertEqual(self.city.asked[0]["$order"], "created_date, sr_number")
        # Times exactly as sent, so no shift to UTC, and points rounded.
        self.assertEqual(
            self.saved("sr_number, created_date, latitude, longitude, duplicate, ward, community_area"),
            [("SR26-00000001", datetime(2026, 11, 28, 10, 0), 41.878, -87.63, False, "42", "32"),
             ("SR26-00000002", datetime(2026, 12, 15, 23, 30), 41.878, -87.63, True, "42", "32")],
        )
        types = {row[0]: row[1] for row in duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()}
        self.assertEqual(set(types), set(ALLOWED) | {"_dlt_load_id", "_dlt_id"})
        for column in ("created_date", "closed_date", "last_modified_date"):
            self.assertEqual(types[column], "TIMESTAMP", column)
        self.assertEqual(types["duplicate"], "BOOLEAN")
        for column in ("latitude", "longitude"):
            self.assertEqual(types[column], "DOUBLE", column)
        for column in ("sr_number", "ward", "community_area", "zip_code"):
            self.assertEqual(types[column], "VARCHAR", column)

    def test_a_load_reads_every_page_and_bookmarks_the_newest_change_of_all(self):
        # Five requests, two to a page. The newest change, on the 20th, is on the middle page.
        rows = [
            city_row(f"SR26-0000000{n}", f"2026-11-28T0{n}:00:00.000", f"2026-12-{day}T09:00:00.000")
            for n, day in enumerate((11, 12, 20, 13, 14), start=1)
        ]
        november = "created_date >= '2026-11-28T00:00:00' AND created_date < '2026-12-01T00:00:00'"
        # The second and third page are asked on from the last row of the page before.
        second_page = (
            f"({november}) AND (created_date > '2026-11-28T02:00:00.000' OR "
            "(created_date = '2026-11-28T02:00:00.000' AND sr_number > 'SR26-00000002'))"
        )
        third_page = (
            f"({november}) AND (created_date > '2026-11-28T04:00:00.000' OR "
            "(created_date = '2026-11-28T04:00:00.000' AND sr_number > 'SR26-00000004'))"
        )

        self.city.answers = {november: rows[:2], second_page: rows[2:4], third_page: rows[4:]}
        # The page size is bound when pages() is defined, so patching PAGE_SIZE would do nothing.
        with mock.patch.object(ch, "pages", functools.partial(ch.pages, page_size=2)):
            asked = self.load()
        self.city.answers = {}

        later = self.load()

        self.assertEqual(
            self.saved("sr_number"),
            [("SR26-00000001",), ("SR26-00000002",), ("SR26-00000003",), ("SR26-00000004",),
             ("SR26-00000005",)],
        )
        self.assertEqual(asked[:3], [november, second_page, third_page])
        # Three days before the newest change of all.
        self.assertEqual(
            later,
            ["last_modified_date >= '2026-12-17T09:00:00' AND created_date >= '2026-11-28T00:00:00'"],
        )

    def test_the_two_years_and_the_end_of_the_load_follow_chicago_s_clock(self):
        # At 07:00 UTC on December 31 it's 1 am that day in Chicago, and still the 30th in
        # California. At 03:00 UTC it's 9 pm on the 30th in Chicago, and already the 31st in UTC.
        for hour, since, end in ((7, "2024-12-31", "2027-01-01"), (3, "2024-12-30", "2026-12-31")):
            with self.subTest(utc_hour=hour):
                with mock.patch.object(ch, "datetime", stopped_at(2026, 12, 31, hour)):
                    asked = self.load(since=None)

                self.assertTrue(asked[0].startswith(f"created_date >= '{since}T00:00:00' AND "), asked[0])
                self.assertTrue(asked[-1].endswith(f"created_date < '{end}T00:00:00'"), asked[-1])

    def test_later_loads_ask_only_for_changes_from_three_days_before_the_newest_one(self):
        self.city.answers = {
            "created_date >= '2026-12-01": [
                city_row("SR26-00000001", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        self.city.answers = {
            "last_modified_date >=": [
                city_row("SR26-00000001", "2026-12-15T08:00:00.000", "2026-12-21T07:00:00.000",
                         status="Completed", closed_date="2026-12-21T07:00:00.000"),
            ],
        }

        second = self.load()
        self.assertEqual(self.city.asked[0]["$order"], "last_modified_date, sr_number")
        third = self.load()

        self.assertEqual(
            second,
            ["last_modified_date >= '2026-12-17T18:30:00' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(
            third,
            ["last_modified_date >= '2026-12-18T07:00:00' AND created_date >= '2026-11-28T00:00:00'"],
        )
        # Every pull is kept, the old version too.
        self.assertEqual(
            sorted(set(self.saved("status, last_modified_date"))),
            [("Completed", datetime(2026, 12, 21, 7, 0)), ("Open", datetime(2026, 12, 20, 18, 30))],
        )

    def test_a_request_with_no_last_modified_time_is_still_saved(self):
        self.city.answers = {
            "created_date >= '2026-12-01": [city_row("SR26-00000001", "2026-12-15T08:00:00.000")],
        }

        self.load()

        self.assertEqual(self.saved("sr_number, last_modified_date"), [("SR26-00000001", None)])

    def test_with_nothing_left_waiting_it_reports_only_this_run(self):
        self.city.answers = {
            "created_date >= '2026-12-01": [
                city_row("SR26-00000001", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        first = self.printed
        self.city.answers = {
            "last_modified_date >=": [
                city_row("SR26-00000002", "2026-12-16T08:00:00.000", "2026-12-21T07:00:00.000"),
            ],
        }

        self.load()

        self.assertEqual(first, [self.loaded_line(1)])
        self.assertEqual(self.printed, [self.loaded_line(1)])

    def assert_the_next_run_saves_what_was_left_and_still_does_its_own(self, fail_a_run):
        """`fail_a_run` runs the loader so that it stops after the rows were downloaded."""
        self.city.answers = {
            "created_date >= '2026-12-01": [
                city_row("SR26-00000001", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        # The city sends rows 2 and 3 to the stopped run only, so they can only be saved
        # from what that run left behind.
        self.city.answers = {
            "last_modified_date >=": [
                city_row("SR26-00000002", "2026-12-16T08:00:00.000", "2026-12-21T06:00:00.000"),
                city_row("SR26-00000003", "2026-12-16T09:00:00.000", "2026-12-21T07:00:00.000"),
            ],
        }
        fail_a_run()
        self.city.answers = {
            "last_modified_date >=": [
                city_row("SR26-00000004", "2026-12-17T08:00:00.000", "2026-12-22T07:00:00.000"),
            ],
        }

        asked = self.load()

        self.assertTrue(asked, "the city was never asked")
        self.assertEqual(
            asked,
            ["last_modified_date >= '2026-12-18T07:00:00' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(
            self.saved("sr_number"),
            [(f"SR26-0000000{n}",) for n in (1, 2, 3, 4)],
        )
        self.assertEqual(
            self.printed,
            ["2 rows left by an earlier run were loaded first", self.loaded_line(1)],
        )
        # dbt reads only Parquet, so nothing may be left in another format.
        files = self.folder.glob("raw/chicago/requests/*")
        self.assertEqual({file.suffix for file in files}, {".parquet"})

    def test_after_a_failed_file_write_the_next_run_loads_both(self):
        def fail_a_run():
            full_disk = OSError(28, "No space left on device")
            with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
                # dlt logs each try, which is caught here to keep the test output clean.
                with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_and_still_does_its_own(fail_a_run)

    def test_after_a_run_stopped_before_normalize_the_next_run_loads_both(self):
        def fail_a_run():
            with mock.patch.object(dlt.Pipeline, "normalize", side_effect=Killed):
                with self.assertRaises(Killed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_and_still_does_its_own(fail_a_run)


class CleanRow(unittest.TestCase):
    def test_keeps_only_the_columns_we_need(self):
        cleaned = ch.clean_row(city_row("SR26-00000001", "2026-12-15T08:00:00.000"))

        self.assertEqual(list(cleaned), ALLOWED)
        self.assertEqual(cleaned["sr_type"], "Pothole in Street Complaint")
        self.assertEqual((cleaned["zip_code"], cleaned["origin"]), ("60602", "Phone Call"))

    def test_rounds_the_point_to_about_100_metres(self):
        cleaned = ch.clean_row({"latitude": "41.878412", "longitude": "-87.629876"})

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (41.878, -87.63))

    def test_a_missing_point_stays_empty(self):
        cleaned = ch.clean_row({"sr_number": "SR26-00000001"})

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (None, None))

    def test_times_become_datetimes_so_dlt_can_compare_them_with_its_bookmark(self):
        cleaned = ch.clean_row({"last_modified_date": "2026-12-26T23:55:49.000"})

        self.assertEqual(cleaned["last_modified_date"], datetime(2026, 12, 26, 23, 55, 49))
        self.assertIsNone(cleaned["last_modified_date"].tzinfo)
        self.assertIsNone(cleaned["closed_date"])

    def test_a_request_that_is_not_a_duplicate_stays_false_not_empty(self):
        self.assertIs(ch.clean_row({"duplicate": False})["duplicate"], False)
        self.assertIs(ch.clean_row({"duplicate": True})["duplicate"], True)


class Windows(unittest.TestCase):
    def test_two_years_before_a_leap_day(self):
        self.assertEqual(ch.two_years_before(date(2028, 2, 29)), date(2026, 2, 28))

    def test_months_cover_the_range_with_no_gap_or_overlap(self):
        self.assertEqual(
            list(ch.month_windows(date(2026, 11, 28), date(2027, 1, 2))),
            [
                (date(2026, 11, 28), date(2026, 12, 1)),
                (date(2026, 12, 1), date(2027, 1, 1)),
                (date(2027, 1, 1), date(2027, 1, 2)),
            ],
        )


class Queries(unittest.TestCase):
    def test_first_load_asks_by_the_day_a_request_was_made(self):
        self.assertEqual(
            ch.made_between(date(2026, 12, 1), date(2027, 1, 1)),
            "created_date >= '2026-12-01T00:00:00' AND created_date < '2027-01-01T00:00:00'",
        )

    def test_later_loads_ask_for_changes_inside_the_two_years(self):
        self.assertEqual(
            ch.changed_since("2026-12-27T08:00:00.000", date(2024, 12, 28)),
            "last_modified_date >= '2026-12-27T08:00:00' "
            "AND created_date >= '2024-12-28T00:00:00'",
        )

    def test_the_bookmark_is_written_the_city_s_way_however_dlt_hands_it_back(self):
        for bookmark in (datetime(2026, 12, 26, 23, 49, 27), "2026-12-26 23:49:27"):
            self.assertIn(
                "last_modified_date >= '2026-12-26T23:49:27' AND",
                ch.changed_since(bookmark, date(2024, 12, 28)),
            )


class Pages(unittest.TestCase):
    def test_reads_on_from_the_last_row_and_quotes_its_request_number(self):
        rows = [
            {"sr_number": f"SR26-0000000{n}", "created_date": f"2026-12-15T0{n}:00:00.000"}
            for n in (1, 2, 3)
        ]
        calls = []

        def get(params):
            calls.append(params)
            return rows[:2] if len(calls) == 1 else rows[2:]

        pages = ch.pages("a = 1", "created_date", get=get, page_size=2)

        self.assertEqual([row for page in pages for row in page], rows)
        self.assertEqual(calls[0]["$where"], "a = 1")
        self.assertEqual(calls[0]["$select"], ",".join(ALLOWED))
        self.assertEqual(calls[0]["$order"], "created_date, sr_number")
        self.assertEqual(calls[0]["$limit"], 2)
        self.assertEqual(
            calls[1]["$where"],
            "(a = 1) AND (created_date > '2026-12-15T02:00:00.000' OR "
            "(created_date = '2026-12-15T02:00:00.000' AND sr_number > 'SR26-00000002'))",
        )
        self.assertNotIn("$offset", calls[1])


if __name__ == "__main__":
    unittest.main()
