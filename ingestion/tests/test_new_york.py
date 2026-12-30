"""Tests for the New York loader. No network: a stand-in answers for the city."""

import contextlib
import functools
import io
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

import dlt
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from dlt.pipeline.exceptions import PipelineStepFailed
from fsspec.implementations.local import LocalFileSystem

from ingestion import new_york as ny

DATA = Path(__file__).resolve().parents[2] / "data"

# Written out here on purpose: these are the only columns that may be asked for or saved.
ALLOWED = [
    "unique_key", "created_date", "closed_date", "system_updated_at", "status", "agency_name",
    "complaint_type", "council_district", "community_board", "latitude", "longitude",
    "incident_zip", "open_data_channel_type",
]


def city_row(number, made, stamped, **more):
    """A row as the city holds it: all text, and empty columns left out of what it sends."""
    row = {
        "unique_key": number,
        "created_date": made,
        ":updated_at": stamped,
        "status": "In Progress",
        "agency_name": "Department of Transportation",
        "complaint_type": "Street Condition",
        "council_district": "38",
        "community_board": "10 BROOKLYN",
        "latitude": "40.6319062550245",
        "longitude": "-74.0097058683023",
        "incident_zip": "11220",
        "open_data_channel_type": "PHONE",
        # Held by the city, but never to be asked for.
        "incident_address": "1 EXAMPLE STREET",
        "resolution_description": "free text",
    }
    return row | more


class FakeCity:
    """Answers by how the question starts, sends only the columns asked for under the names
    asked for, and takes notes.
    """

    def __init__(self):
        self.answers = {}
        self.asked = []

    def get(self, url, params, timeout):
        self.asked.append(params)
        asked_for = [item.partition(" as ") for item in params["$select"].split(",")]
        rows = next((r for start, r in self.answers.items() if params["$where"].startswith(start)), [])
        if isinstance(rows, Exception):
            raise rows
        rows = [
            {alias or name: row[name] for name, _, alias in asked_for if row.get(name) is not None}
            for row in rows
        ]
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
        patch = mock.patch.object(ny.requests, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)

    def load(self, pipeline="ny_test", since="2026-11-28"):
        """Run the loader as the command line would. Returns what it asked the city."""
        self.city.asked.clear()
        argv = ["new_york.py", "--pipeline", pipeline,
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state")]
        if since:
            argv += ["--since", since]
        printed = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(printed):
            ny.main()
        self.printed = printed.getvalue().splitlines()
        return [params["$where"] for params in self.city.asked]

    def raw_files(self):
        folder = self.folder / "raw" / "new_york" / "requests"
        return f"read_parquet('{folder}/*.parquet', union_by_name=true)"

    def saved(self, columns):
        if not list(self.folder.glob("raw/new_york/requests/*.parquet")):
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by all").fetchall()

    def loaded_line(self, rows):
        """What the loader says about the rows of its own run."""
        return f"{rows} rows loaded into {self.folder / 'raw' / 'new_york' / 'requests'}"

    def test_first_load_goes_month_by_month_and_saves_only_what_we_need(self):
        self.city.answers = {
            "created_date >= '2026-11-28": [
                city_row("71000001", "2026-11-28T10:00:00.000", "2026-11-30T02:30:54.880Z"),
            ],
            "created_date >= '2026-12-01": [
                city_row("71000002", "2026-12-15T23:30:00.000", "2026-12-17T02:31:16.893Z",
                         status="Closed", closed_date="2026-12-16T08:00:00.000"),
            ],
        }

        asked = self.load()

        self.assertEqual(
            asked[:1],
            ["created_date >= '2026-11-28T00:00:00' AND created_date < '2026-12-01T00:00:00'"],
        )
        self.assertTrue(asked[1].startswith("created_date >= '2026-12-01T00:00:00' AND "))
        self.assertEqual(self.city.asked[0]["$order"], "created_date, unique_key")
        # Times as New York sends them, so no shift to UTC, and points rounded.
        self.assertEqual(
            self.saved("unique_key, created_date, latitude, longitude"),
            [("71000001", datetime(2026, 11, 28, 10, 0), 40.632, -74.01),
             ("71000002", datetime(2026, 12, 15, 23, 30), 40.632, -74.01)],
        )
        # The stamp is the same moment the city sent.
        self.assertEqual(
            self.saved("system_updated_at at time zone 'UTC'"),
            [(datetime(2026, 11, 30, 2, 30, 54, 880000),),
             (datetime(2026, 12, 17, 2, 31, 16, 893000),)],
        )
        types = {row[0]: row[1] for row in duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()}
        self.assertEqual(set(types), set(ALLOWED) | {"_dlt_load_id", "_dlt_id"})
        for column in ("created_date", "closed_date"):
            self.assertEqual(types[column], "TIMESTAMP", column)
        self.assertEqual(types["system_updated_at"], "TIMESTAMP WITH TIME ZONE")
        for column in ("latitude", "longitude"):
            self.assertEqual(types[column], "DOUBLE", column)

    def test_a_load_reads_every_page_and_bookmarks_the_newest_stamp_of_all(self):
        # Five requests, two to a page. The newest stamp, on the 20th, is on the middle page.
        rows = [
            city_row(f"7100000{n}", f"2026-11-28T0{n}:00:00.000", f"2026-12-{day}T02:31:00.000Z")
            for n, day in enumerate((11, 12, 20, 13, 14), start=1)
        ]
        november = "created_date >= '2026-11-28T00:00:00' AND created_date < '2026-12-01T00:00:00'"
        # The second and third page are asked on from the last row of the page before.
        second_page = (
            f"({november}) AND (created_date > '2026-11-28T02:00:00.000' OR "
            "(created_date = '2026-11-28T02:00:00.000' AND unique_key > '71000002'))"
        )
        third_page = (
            f"({november}) AND (created_date > '2026-11-28T04:00:00.000' OR "
            "(created_date = '2026-11-28T04:00:00.000' AND unique_key > '71000004'))"
        )

        self.city.answers = {november: rows[:2], second_page: rows[2:4], third_page: rows[4:]}
        # The page size is bound when pages() is defined, so patching PAGE_SIZE would do nothing.
        with mock.patch.object(ny, "pages", functools.partial(ny.pages, page_size=2)):
            asked = self.load()
        self.city.answers = {}

        later = self.load()

        self.assertEqual(
            self.saved("unique_key"),
            [("71000001",), ("71000002",), ("71000003",), ("71000004",), ("71000005",)],
        )
        self.assertEqual(asked[:3], [november, second_page, third_page])
        # A day before the newest stamp of all.
        self.assertEqual(
            later,
            [":updated_at >= '2026-12-19T02:31:00Z' AND created_date >= '2026-11-28T00:00:00'"],
        )

    def test_the_two_years_and_the_end_of_the_load_follow_new_york_s_clock(self):
        # At 03:00 UTC on January 1 it's still 10 pm on December 31 in New York. At 05:30 UTC it's
        # half past midnight there, and still December 31 in California. Both moments are in the
        # past on purpose, so a date read some other way than through this clock can't match.
        for clock, since, end in (((3, 0), "2023-12-31", "2026-01-01"),
                                  ((5, 30), "2024-01-01", "2026-01-02")):
            with self.subTest(utc=clock):
                with mock.patch.object(ny, "datetime", stopped_at(2026, 1, 1, *clock)):
                    asked = self.load(since=None)

                self.assertTrue(asked[0].startswith(f"created_date >= '{since}T00:00:00' AND "), asked[0])
                self.assertTrue(asked[-1].endswith(f"created_date < '{end}T00:00:00'"), asked[-1])

    def test_later_loads_ask_for_changes_from_a_day_before_the_newest_stamp(self):
        self.city.answers = {
            "created_date >= '2026-12-01": [
                city_row("71000001", "2026-12-15T08:00:00.000", "2026-12-20T02:30:58.745Z"),
            ],
        }
        self.load()
        self.city.answers = {
            ":updated_at >=": [
                city_row("71000001", "2026-12-15T08:00:00.000", "2026-12-21T02:31:00.000Z",
                         status="Closed", closed_date="2026-12-20T07:00:00.000"),
            ],
        }

        second = self.load()
        third = self.load()

        self.assertEqual(
            second,
            [":updated_at >= '2026-12-19T02:30:58Z' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(
            third,
            [":updated_at >= '2026-12-20T02:31:00Z' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(self.city.asked[0]["$order"], ":updated_at, unique_key")
        # The old version is kept beside the new one.
        self.assertEqual(
            sorted(set(self.saved("status, closed_date"))),
            [("Closed", datetime(2026, 12, 20, 7, 0)), ("In Progress", None)],
        )

    def load_then_change(self, first_rows, later_rows):
        """A first load of the first rows, then a later one where the city sends the later rows."""
        self.city.answers = {"created_date >= '2026-12-01": first_rows}
        self.load()
        self.city.answers = {":updated_at >=": later_rows}
        self.load()

    def test_a_re_stamped_row_with_the_same_values_is_not_saved_again(self):
        # The city re-stamps over 100,000 rows a night that mostly haven't changed. An empty
        # value counts as the same value too.
        made = "2026-12-15T08:00:00.000"

        self.load_then_change(
            [city_row("71000001", made, "2026-12-20T02:30:58.745Z", incident_zip="")],
            [
                # Sent with other digits in its point, which round the same.
                city_row("71000001", made, "2026-12-21T02:31:00.000Z", incident_zip="",
                         latitude="40.6320000000001"),
                city_row("71000002", made, "2026-12-21T02:31:00.000Z"),
            ],
        )

        self.assertEqual(self.saved("unique_key"), [("71000001",), ("71000002",)])
        self.assertEqual(self.printed, [self.loaded_line(1)])

    def test_a_change_in_any_value_but_the_stamp_saves_a_new_version(self):
        changes = [
            {"created_date": "2026-12-15T08:00:01.000"},
            {"closed_date": "2026-12-20T07:00:00.000"},
            {"status": "Closed"},
            {"agency_name": "Department of Sanitation"},
            {"complaint_type": "Graffiti"},
            {"council_district": "39"},
            {"community_board": "11 BROOKLYN"},
            {"latitude": "40.6339"},
            {"longitude": "-74.0119"},
            {"incident_zip": "11221"},
            {"open_data_channel_type": "ONLINE"},
            {"open_data_channel_type": None},  # a value taken away
        ]
        made = "2026-12-15T08:00:00.000"
        numbers = [str(71000001 + n) for n in range(len(changes))]

        self.load_then_change(
            [city_row(number, made, "2026-12-20T02:30:58.745Z") for number in numbers],
            [
                city_row(number, made, "2026-12-21T02:31:00.000Z") | change
                for number, change in zip(numbers, changes)
            ],
        )

        self.assertEqual(self.printed, [self.loaded_line(len(changes))])
        self.assertEqual(len(self.saved("unique_key")), 2 * len(changes))

    def test_it_compares_with_the_newest_saved_version_not_an_older_one(self):
        # Open, then closed, then open again: the last one equals an old version, and is news.
        first = city_row("71000001", "2026-12-15T08:00:00.000", "2026-12-20T02:30:58.745Z")
        self.load_then_change(
            [first], [first | {":updated_at": "2026-12-21T02:31:00.000Z", "status": "Closed"}]
        )
        self.city.answers = {":updated_at >=": [first | {":updated_at": "2026-12-22T02:31:00.000Z"}]}

        self.load()

        self.assertEqual(self.printed, [self.loaded_line(1)])
        self.assertEqual(
            self.saved("system_updated_at at time zone 'UTC', status"),
            [(datetime(2026, 12, 20, 2, 30, 58, 745000), "In Progress"),
             (datetime(2026, 12, 21, 2, 31), "Closed"),
             (datetime(2026, 12, 22, 2, 31), "In Progress")],
        )

    def files(self):
        return sorted(self.folder.glob("raw/new_york/requests/*.parquet"))

    def test_the_bookmark_moves_on_when_every_row_is_skipped(self):
        first = city_row("71000001", "2026-12-15T08:00:00.000", "2026-12-20T02:30:58.745Z")
        self.load_then_change([first], [first | {":updated_at": "2026-12-25T02:31:00.000Z"}])
        files_before = self.files()

        third = self.load()

        self.assertEqual(
            third,
            [":updated_at >= '2026-12-24T02:31:00Z' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(self.files(), files_before)
        self.assertEqual(self.printed, [self.loaded_line(0)])

    def test_a_first_load_that_skips_every_row_still_sets_the_bookmark(self):
        first = city_row("71000001", "2026-12-15T08:00:00.000", "2026-12-20T02:30:58.745Z")
        self.city.answers = {"created_date >= '2026-12-01": [first]}
        self.load()
        self.city.answers = {
            "created_date >= '2026-12-01": [first | {":updated_at": "2026-12-25T02:31:00.000Z"}]
        }
        self.load(pipeline="ny_again")
        self.city.answers = {}

        asked = self.load(pipeline="ny_again")

        self.assertEqual(
            asked,
            [":updated_at >= '2026-12-24T02:31:00Z' AND created_date >= '2026-11-28T00:00:00'"],
        )

    def assert_the_next_run_saves_what_was_left_without_doubling_it(self, fail_a_run):
        """`fail_a_run` runs the loader so that it stops after the rows were downloaded."""
        made = "2026-12-15T08:00:00.000"
        first = city_row("71000001", made, "2026-12-20T02:30:58.745Z")
        self.city.answers = {"created_date >= '2026-12-01": [first]}
        self.load()
        changed = first | {":updated_at": "2026-12-21T02:31:00.000Z", "status": "Closed"}
        new = city_row("71000002", made, "2026-12-21T02:31:00.000Z")
        self.city.answers = {":updated_at >=": [changed, new]}
        fail_a_run()

        asked = self.load()  # the overlap sends both rows again

        self.assertEqual(
            asked,
            [":updated_at >= '2026-12-20T02:31:00Z' AND created_date >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(
            self.saved("unique_key, status"),
            [("71000001", "Closed"), ("71000001", "In Progress"), ("71000002", "In Progress")],
        )
        self.assertEqual(
            self.printed,
            ["2 rows left by an earlier run were loaded first", self.loaded_line(0)],
        )
        # dbt reads only Parquet, so nothing may be left in another format.
        files = self.folder.glob("raw/new_york/requests/*")
        self.assertEqual({file.suffix for file in files}, {".parquet"})

    def test_after_a_failed_file_write_the_next_run_loads_what_was_left(self):
        def fail_a_run():
            full_disk = OSError(28, "No space left on device")
            with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
                # dlt logs each try, which is caught here to keep the test output clean.
                with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_without_doubling_it(fail_a_run)

    def test_after_a_run_stopped_before_normalize_the_next_run_loads_what_was_left(self):
        def fail_a_run():
            with mock.patch.object(dlt.Pipeline, "normalize", side_effect=Killed):
                with self.assertRaises(Killed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_without_doubling_it(fail_a_run)

    def test_a_download_that_stops_part_way_saves_nothing_and_no_bookmark(self):
        row = city_row("71000001", "2026-11-28T10:00:00.000", "2026-11-30T02:30:54.880Z")
        self.city.answers = {
            "created_date >= '2026-11-28": [row],
            "created_date >= '2026-12-01": ConnectionError("the city hung up"),
        }
        with self.assertRaises(PipelineStepFailed):
            self.load()
        self.assertEqual(self.saved("unique_key"), [])
        self.city.answers = {"created_date >= '2026-11-28": [row]}

        asked = self.load()

        # Months are read by the day made, so a bookmark from the first one would skip the rest.
        self.assertTrue(asked[0].startswith("created_date >= '2026-11-28"), asked)
        self.assertEqual(self.saved("unique_key"), [("71000001",)])

    def test_fetching_everything_again_saves_only_what_differs(self):
        # CONTEXT.md: to fetch everything again, use a new --pipeline name.
        made = "2026-12-15T08:00:00.000"
        kept = city_row("71000001", made, "2026-12-20T02:30:58.745Z")
        changed = city_row("71000002", made, "2026-12-20T02:30:58.745Z")
        self.city.answers = {"created_date >= '2026-12-01": [kept, changed]}
        self.load()
        self.city.answers = {"created_date >= '2026-12-01": [kept, changed | {"status": "Closed"}]}

        asked = self.load(pipeline="ny_again")

        # By the day made, so a first load and not the changes since a bookmark.
        self.assertTrue(all(where.startswith("created_date >= ") for where in asked), asked)
        self.assertEqual(self.printed, [self.loaded_line(1)])
        self.assertEqual(len(self.saved("unique_key")), 3)


class NewestSaved(unittest.TestCase):
    def test_newest_is_the_latest_stamp_and_for_equal_stamps_the_latest_load(self):
        older, newer = "2026-12-21T02:31:00.000Z", "2026-12-22T02:31:00.000Z"
        first_load, second_load = "1798000000.0", "1798100000.0"
        # Request, status, stamp, load. The version to be found is always the "Closed" one.
        versions = [
            # The newer stamp arrived first, so the stamp has to count before the load.
            ("71000001", "Closed", newer, first_load),
            ("71000001", "In Progress", older, second_load),
            # The same stamp twice, so the later load wins, whichever row is read first.
            ("71000002", "Closed", newer, second_load),
            ("71000002", "In Progress", newer, first_load),
            ("71000003", "In Progress", newer, first_load),
            ("71000003", "Closed", newer, second_load),
        ]
        rows = [
            ny.clean_row({"unique_key": number, "status": status, "system_updated_at": stamp})
            | {"_dlt_load_id": load}
            for number, status, stamp, load in versions
        ]
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        # One file, so the order the rows are read in is the order written here.
        pq.write_table(pa.Table.from_pylist(rows), Path(folder.name) / "saved.parquet")

        found = ny.newest_saved(Path(folder.name), ["71000001", "71000002", "71000003"])

        status = ny.COMPARED.index("status")
        self.assertEqual(
            {number: row[status] for number, row in found.items()},
            {"71000001": "Closed", "71000002": "Closed", "71000003": "Closed"},
        )


class CleanRow(unittest.TestCase):
    def test_keeps_only_the_columns_we_need(self):
        row = {
            "unique_key": "71000001",
            "complaint_type": "Graffiti",
            "incident_address": "1 EXAMPLE STREET",
            "resolution_description": "free text",
        }

        cleaned = ny.clean_row(row)

        self.assertEqual(set(cleaned), set(ny.COLUMNS))
        self.assertEqual(cleaned["complaint_type"], "Graffiti")

    def test_rounds_the_point_to_about_100_metres(self):
        cleaned = ny.clean_row({"latitude": "40.6319062550245", "longitude": "-74.0097058683023"})

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (40.632, -74.01))

    def test_times_become_datetimes_and_only_the_update_time_has_a_zone(self):
        cleaned = ny.clean_row({
            "created_date": "2026-12-15T23:55:49.000",
            "system_updated_at": "2026-12-22T02:30:58.745Z",
        })

        self.assertEqual(cleaned["created_date"], datetime(2026, 12, 15, 23, 55, 49))
        self.assertIsNone(cleaned["created_date"].tzinfo)
        self.assertEqual(
            cleaned["system_updated_at"],
            datetime(2026, 12, 22, 2, 30, 58, 745000, tzinfo=timezone.utc),
        )
        self.assertIsNone(cleaned["closed_date"])

    def test_a_missing_point_stays_empty(self):
        cleaned = ny.clean_row({"unique_key": "71000001"})

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (None, None))


class Windows(unittest.TestCase):
    def test_two_years_before_a_leap_day(self):
        self.assertEqual(ny.two_years_before(date(2028, 2, 29)), date(2026, 2, 28))

    def test_months_cover_the_range_with_no_gap_or_overlap(self):
        self.assertEqual(
            list(ny.month_windows(date(2026, 11, 28), date(2027, 1, 2))),
            [
                (date(2026, 11, 28), date(2026, 12, 1)),
                (date(2026, 12, 1), date(2027, 1, 1)),
                (date(2027, 1, 1), date(2027, 1, 2)),
            ],
        )


class Queries(unittest.TestCase):
    def test_first_load_asks_by_the_day_a_request_was_made(self):
        self.assertEqual(
            ny.made_between(date(2026, 12, 1), date(2027, 1, 1)),
            "created_date >= '2026-12-01T00:00:00' AND created_date < '2027-01-01T00:00:00'",
        )

    def test_later_loads_ask_for_changes_inside_the_two_years(self):
        self.assertEqual(
            ny.changed_since("2026-12-27T02:30:54.880Z", date(2024, 12, 28)),
            ":updated_at >= '2026-12-27T02:30:54Z' AND created_date >= '2024-12-28T00:00:00'",
        )

    def test_the_bookmark_is_written_in_utc_however_dlt_hands_it_back(self):
        for bookmark in (
            datetime(2026, 12, 27, 2, 30, 54, tzinfo=timezone.utc),
            datetime(2026, 12, 26, 21, 30, 54, tzinfo=ZoneInfo("America/New_York")),
            "2026-12-27 02:30:54+00:00",
        ):
            self.assertIn(
                ":updated_at >= '2026-12-27T02:30:54Z' AND",
                ny.changed_since(bookmark, date(2024, 12, 28)),
            )


class Pages(unittest.TestCase):
    def pages(self, order_by, rows):
        """Read the rows two to a page. Returns what came back and what was asked."""
        calls = []

        def get(params):
            calls.append(params)
            return rows[:2] if len(calls) == 1 else rows[2:]

        read = [row for page in ny.pages("a = 1", order_by, get=get, page_size=2) for row in page]
        return read, calls

    def test_reads_on_from_the_last_row_instead_of_counting_rows(self):
        rows = [
            {"unique_key": f"7100000{n}", "created_date": f"2026-12-15T0{n}:00:00.000"}
            for n in (1, 2, 3)
        ]

        read, calls = self.pages("created_date", rows)

        self.assertEqual(read, rows)
        self.assertEqual(calls[0]["$where"], "a = 1")
        self.assertEqual(calls[0]["$order"], "created_date, unique_key")
        # The request number is text, so it is quoted.
        self.assertEqual(
            calls[1]["$where"],
            "(a = 1) AND (created_date > '2026-12-15T02:00:00.000' OR "
            "(created_date = '2026-12-15T02:00:00.000' AND unique_key > '71000002'))",
        )
        self.assertNotIn("$offset", calls[1])

    def test_changes_are_read_on_from_the_stamp_exactly_as_the_city_sent_it(self):
        # The city stamps thousands of rows with the same moment, milliseconds included.
        stamp = "2026-12-22T02:30:58.745Z"
        rows = [{"unique_key": f"7100000{n}", "system_updated_at": stamp} for n in (1, 2, 3)]

        read, calls = self.pages(":updated_at", rows)

        self.assertEqual(read, rows)
        self.assertEqual(calls[0]["$order"], ":updated_at, unique_key")
        self.assertEqual(
            calls[1]["$where"],
            f"(a = 1) AND (:updated_at > '{stamp}' OR "
            f"(:updated_at = '{stamp}' AND unique_key > '71000002'))",
        )

    def test_asks_for_the_allowed_columns_and_the_update_time_under_its_own_name(self):
        calls = []

        list(ny.pages("a = 1", "created_date", get=lambda params: calls.append(params) or []))

        self.assertEqual(
            calls[0]["$select"],
            "unique_key,created_date,closed_date,:updated_at as system_updated_at,status,"
            "agency_name,complaint_type,council_district,community_board,latitude,longitude,"
            "incident_zip,open_data_channel_type",
        )
        self.assertEqual(calls[0]["$limit"], 50_000)


if __name__ == "__main__":
    unittest.main()
