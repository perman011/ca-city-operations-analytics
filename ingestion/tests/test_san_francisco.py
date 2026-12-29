"""Tests for the San Francisco loader. No network: a stand-in answers for the city."""

import contextlib
import io
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest import mock

import dlt
import duckdb
from dlt.pipeline.exceptions import PipelineStepFailed
from fsspec.implementations.local import LocalFileSystem

from ingestion import san_francisco as sf

DATA = Path(__file__).resolve().parents[2] / "data"

# Written out here on purpose: these are the only columns that may be asked for or saved.
ALLOWED = [
    "service_request_id", "requested_datetime", "closed_date", "updated_datetime",
    "status_description", "agency_responsible", "service_name", "supervisor_district",
    "analysis_neighborhood", "lat", "long",
]


def city_row(number, made, updated=None, **more):
    """A row as the city sends it: all text, and empty columns left out."""
    row = {
        "service_request_id": number,
        "requested_datetime": made,
        "status_description": "Open",
        "agency_responsible": "PW - Other",
        "service_name": "General Request",
        "supervisor_district": "6.0",
        "analysis_neighborhood": "Mission",
        "lat": "37.7601234567",
        "long": "-122.4151234567",
        "address": "1 Example St",
    }
    if updated:
        row["updated_datetime"] = updated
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


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.city = FakeCity()
        patch = mock.patch.object(sf.requests, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)

    def load(self):
        """Run the loader as the command line would. Returns what it asked the city."""
        self.city.asked.clear()
        argv = ["san_francisco.py", "--since", "2026-11-28", "--pipeline", "sf_test",
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state")]
        printed = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(printed):
            sf.main()
        self.printed = printed.getvalue().splitlines()
        return [params["$where"] for params in self.city.asked]

    def raw_files(self):
        folder = self.folder / "raw" / "san_francisco" / "requests"
        return f"read_parquet('{folder}/*.parquet', union_by_name=true)"

    def saved(self, columns):
        if not list(self.folder.glob("raw/san_francisco/requests/*.parquet")):
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by all").fetchall()

    def loaded_line(self, rows):
        """What the loader says about the rows of its own run."""
        return f"{rows} rows loaded into {self.folder / 'raw' / 'san_francisco' / 'requests'}"

    def test_first_load_goes_month_by_month_and_saves_only_what_we_need(self):
        self.city.answers = {
            "requested_datetime >= '2026-11-28": [
                city_row("1", "2026-11-28T10:00:00.000", "2026-11-29T09:00:00.000"),
            ],
            "requested_datetime >= '2026-12-01": [
                city_row("2", "2026-12-15T23:30:00.000", "2026-12-16T08:00:00.000",
                         status_description="Closed", closed_date="2026-12-16T08:00:00.000"),
            ],
        }

        asked = self.load()

        self.assertEqual(
            asked[:1],
            ["requested_datetime >= '2026-11-28T00:00:00' AND requested_datetime < '2026-12-01T00:00:00'"],
        )
        self.assertTrue(asked[1].startswith("requested_datetime >= '2026-12-01T00:00:00' AND "))
        self.assertEqual(self.city.asked[0]["$select"], ",".join(ALLOWED))
        # Times exactly as sent, so no shift to UTC, and points rounded.
        self.assertEqual(
            self.saved("service_request_id, requested_datetime, lat, long"),
            [("1", datetime(2026, 11, 28, 10, 0), 37.76, -122.415),
             ("2", datetime(2026, 12, 15, 23, 30), 37.76, -122.415)],
        )
        types = {row[0]: row[1] for row in duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()}
        self.assertEqual(set(types), set(ALLOWED) | {"_dlt_load_id", "_dlt_id"})
        for column in ("requested_datetime", "closed_date", "updated_datetime"):
            self.assertEqual(types[column], "TIMESTAMP", column)

    def test_later_loads_ask_only_for_changes_from_a_day_before_the_newest_one(self):
        self.city.answers = {
            "requested_datetime >= '2026-12-01": [
                city_row("1", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        self.city.answers = {
            "updated_datetime >=": [
                city_row("1", "2026-12-15T08:00:00.000", "2026-12-21T07:00:00.000",
                         status_description="Closed", closed_date="2026-12-21T07:00:00.000"),
            ],
        }

        second = self.load()
        third = self.load()

        self.assertEqual(
            second,
            ["updated_datetime >= '2026-12-19T18:30:00' AND requested_datetime >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(
            third,
            ["updated_datetime >= '2026-12-20T07:00:00' AND requested_datetime >= '2026-11-28T00:00:00'"],
        )
        # Every pull is kept, the old version too.
        self.assertEqual(
            sorted(set(self.saved("status_description, updated_datetime"))),
            [("Closed", datetime(2026, 12, 21, 7, 0)), ("Open", datetime(2026, 12, 20, 18, 30))],
        )

    def test_a_request_with_no_update_time_is_still_saved(self):
        self.city.answers = {
            "requested_datetime >= '2026-12-01": [city_row("1", "2026-12-15T08:00:00.000")],
        }

        self.load()

        self.assertEqual(self.saved("service_request_id, updated_datetime"), [("1", None)])

    def test_with_nothing_left_waiting_it_reports_only_this_run(self):
        self.city.answers = {
            "requested_datetime >= '2026-12-01": [
                city_row("1", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        first = self.printed
        self.city.answers = {
            "updated_datetime >=": [
                city_row("2", "2026-12-16T08:00:00.000", "2026-12-21T07:00:00.000"),
            ],
        }

        self.load()

        self.assertEqual(first, [self.loaded_line(1)])
        self.assertEqual(self.printed, [self.loaded_line(1)])

    def assert_the_next_run_saves_what_was_left_and_still_does_its_own(self, fail_a_run):
        """`fail_a_run` runs the loader so that it stops after the rows were downloaded."""
        self.city.answers = {
            "requested_datetime >= '2026-12-01": [
                city_row("1", "2026-12-15T08:00:00.000", "2026-12-20T18:30:00.000"),
            ],
        }
        self.load()
        # The city sends rows 2 and 3 to the stopped run only, so they can only be saved
        # from what that run left behind.
        self.city.answers = {
            "updated_datetime >=": [
                city_row("2", "2026-12-16T08:00:00.000", "2026-12-21T06:00:00.000"),
                city_row("3", "2026-12-16T09:00:00.000", "2026-12-21T07:00:00.000"),
            ],
        }
        fail_a_run()
        self.city.answers = {
            "updated_datetime >=": [
                city_row("4", "2026-12-17T08:00:00.000", "2026-12-22T07:00:00.000"),
            ],
        }

        asked = self.load()

        self.assertTrue(asked, "the city was never asked")
        self.assertEqual(
            asked,
            ["updated_datetime >= '2026-12-20T07:00:00' AND requested_datetime >= '2026-11-28T00:00:00'"],
        )
        self.assertEqual(self.saved("service_request_id"), [("1",), ("2",), ("3",), ("4",)])
        self.assertEqual(
            self.printed,
            ["2 rows left by an earlier run were loaded first", self.loaded_line(1)],
        )
        # dbt reads only Parquet, so nothing may be left in another format.
        files = self.folder.glob("raw/san_francisco/requests/*")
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
        row = {
            "service_request_id": "1",
            "service_name": "Graffiti",
            "address": "1 Example St",
            "status_notes": "free text",
        }

        cleaned = sf.clean_row(row)

        self.assertEqual(set(cleaned), set(sf.COLUMNS))
        self.assertEqual(cleaned["service_name"], "Graffiti")

    def test_rounds_the_point_to_about_100_metres(self):
        cleaned = sf.clean_row({"lat": "37.800412", "long": "-122.440987"})

        self.assertEqual((cleaned["lat"], cleaned["long"]), (37.8, -122.441))

    def test_times_become_datetimes_so_dlt_can_compare_them_with_its_bookmark(self):
        cleaned = sf.clean_row({"updated_datetime": "2026-12-26T23:55:49.000"})

        self.assertEqual(cleaned["updated_datetime"], datetime(2026, 12, 26, 23, 55, 49))
        self.assertIsNone(cleaned["updated_datetime"].tzinfo)
        self.assertIsNone(cleaned["closed_date"])

    def test_a_missing_point_stays_empty(self):
        cleaned = sf.clean_row({"service_request_id": "1"})

        self.assertEqual((cleaned["lat"], cleaned["long"]), (None, None))


class Windows(unittest.TestCase):
    def test_two_years_before_a_leap_day(self):
        self.assertEqual(sf.two_years_before(date(2028, 2, 29)), date(2026, 2, 28))

    def test_months_cover_the_range_with_no_gap_or_overlap(self):
        self.assertEqual(
            list(sf.month_windows(date(2026, 11, 28), date(2027, 1, 2))),
            [
                (date(2026, 11, 28), date(2026, 12, 1)),
                (date(2026, 12, 1), date(2027, 1, 1)),
                (date(2027, 1, 1), date(2027, 1, 2)),
            ],
        )


class Queries(unittest.TestCase):
    def test_first_load_asks_by_the_day_a_request_was_made(self):
        self.assertEqual(
            sf.made_between(date(2026, 12, 1), date(2027, 1, 1)),
            "requested_datetime >= '2026-12-01T00:00:00' "
            "AND requested_datetime < '2027-01-01T00:00:00'",
        )

    def test_later_loads_ask_for_changes_inside_the_two_years(self):
        self.assertEqual(
            sf.changed_since("2026-12-27T08:00:00.000", date(2024, 12, 28)),
            "updated_datetime >= '2026-12-27T08:00:00' "
            "AND requested_datetime >= '2024-12-28T00:00:00'",
        )

    def test_the_bookmark_is_written_the_city_s_way_however_dlt_hands_it_back(self):
        for bookmark in (datetime(2026, 12, 26, 23, 49, 27), "2026-12-26 23:49:27"):
            self.assertIn(
                "updated_datetime >= '2026-12-26T23:49:27' AND",
                sf.changed_since(bookmark, date(2024, 12, 28)),
            )


class Pages(unittest.TestCase):
    def test_reads_on_from_the_last_row_instead_of_counting_rows(self):
        rows = [
            {"service_request_id": str(n), "updated_datetime": f"2026-12-15T0{n}:00:00.000"}
            for n in (1, 2, 3)
        ]
        calls = []

        def get(params):
            calls.append(params)
            return rows[:2] if len(calls) == 1 else rows[2:]

        pages = sf.pages("a = 1", "updated_datetime", get=get, page_size=2)

        self.assertEqual([row for page in pages for row in page], rows)
        self.assertEqual(calls[0]["$where"], "a = 1")
        self.assertEqual(
            calls[1]["$where"],
            "(a = 1) AND (updated_datetime > '2026-12-15T02:00:00.000' OR "
            "(updated_datetime = '2026-12-15T02:00:00.000' AND service_request_id > 2))",
        )
        self.assertNotIn("$offset", calls[1])


if __name__ == "__main__":
    unittest.main()
