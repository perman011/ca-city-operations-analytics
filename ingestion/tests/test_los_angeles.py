"""Tests for the Los Angeles loader. No network: a stand-in answers for the city."""

import contextlib
import csv
import io
import json
import operator
import re
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest import mock

import dlt
import duckdb
import jinja2
import requests
from dlt.pipeline.exceptions import PipelineStepFailed
from fsspec.implementations.local import LocalFileSystem
from requests.adapters import HTTPAdapter

from ingestion import los_angeles as la

DATA = Path(__file__).resolve().parents[2] / "data"
TRANSFORM = Path(__file__).resolve().parents[2] / "transform"
SEED = TRANSFORM / "seeds" / "la_departments.csv"

# Written out here on purpose: the only columns that may be asked for, and the names saved.
ASKED = [
    "casenumber", "status", "type", "department_name__c", "locator_council_district",
    "locator_sr_neigborhood_council_1", "createddate", "closeddate", "systemmodstamp",
    "geolocation__latitude__s", "geolocation__longitude__s",
]
SAVED = [
    "casenumber", "status", "type", "department_name", "council_district",
    "neighborhood_council", "createddate", "closeddate", "systemmodstamp",
    "latitude", "longitude", "source_dataset",
]
NEW_2026 = "2cy6-i7zn"
NEW_2025 = "73a2-6ar5"
# The old system has its own column names, and keeps them when saved.
OLD_ASKED = [
    "srnumber", "status", "requesttype", "owner", "ncname", "cd",
    "createddate", "closeddate", "updateddate", "latitude", "longitude",
]
OLD_SAVED = [*OLD_ASKED, "source_dataset"]
OLD_2025 = "h73f-gn57"
OLD_2024 = "b7dx-7gc3"
NEW_DATASETS = [NEW_2026, NEW_2025]
OLD_DATASETS = [OLD_2025, OLD_2024]


def old_row(number, made, changed=None, **more):
    """A row as the old system sends it: all text, and empty columns left out."""
    row = {
        "srnumber": number,
        "createddate": made,
        "status": "Open",
        "requesttype": "Bulky Items",
        "owner": "LASAN",
        "ncname": "South Central",
        "cd": "9",
        "latitude": "34.0270144332",
        "longitude": "-118.267546349",
        "address": "1 Example St",  # never to be asked for or saved
    }
    if changed:
        row["updateddate"] = changed
    return row | more


def city_row(number, made, changed=None, **more):
    """A row as the city sends it: all text, and empty columns left out."""
    row = {
        "casenumber": number,
        "createddate": made,
        "status": "New",
        "type": "Graffiti Removal",
        "department_name__c": "BSS",
        "locator_council_district": "13",
        "locator_sr_neigborhood_council_1": "SILVER LAKE NC",
        "geolocation__latitude__s": "34.052234567000000",
        "geolocation__longitude__s": "-118.243684567000000",
        "address__c": "1 Example St",  # never to be asked for or saved
    }
    if changed:
        row["systemmodstamp"] = changed
    return row | more


COMPARISON = re.compile(r"(:id|[a-z_0-9]+) (>=|>|<|=) '([^']*)'")
TESTS = {">=": operator.ge, ">": operator.gt, "<": operator.lt, "=": operator.eq}


def server_key(column, value):
    """What the city sorts and compares by. A row id's text doesn't sort the city's way."""
    return 999 - int(value.removeprefix("row-")) if column == ":id" else value


class FakeCity:
    """Stands in for data.lacity.org: each dataset filters, orders and limits its own rows."""

    def __init__(self):
        self.rows = {dataset: [] for dataset in (*NEW_DATASETS, *OLD_DATASETS)}
        self.asked = []  # (dataset, params)
        self.down = {}  # dataset -> how many questions it answers before only giving errors
        self.no_list = None  # a question holding this text gets {} back, not a list of rows

    def get(self, url, params):
        dataset = url.removeprefix("https://data.lacity.org/resource/").removesuffix(".json")
        self.asked.append((dataset, params))
        answers = self.down.get(dataset)
        if answers is not None and [name for name, _ in self.asked].count(dataset) > answers:
            raise requests.HTTPError("503 Server Error")
        others = set(params) - {"$select", "$where", "$order", "$limit"}
        if others:  # $offset times out on the real city
            raise AssertionError(f"not a way we may page: {sorted(others)}")
        rows = [row | {":id": f"row-{999 - n}"} for n, row in enumerate(self.rows[dataset])]
        rows = [row for row in rows if self.matches(row, params["$where"])]
        order = params["$order"].split(", ")
        rows.sort(key=lambda row: [
            (row.get(column) is None, server_key(column, row.get(column, ""))) for column in order
        ])
        columns = params["$select"].split(",")
        sent = [{c: row[c] for c in columns if c in row} for row in rows[: params["$limit"]]]
        if self.no_list and self.no_list in params["$where"]:
            sent = {}
        return mock.Mock(
            status_code=200, headers={"Content-Type": "application/json"},
            **{"json.return_value": sent},
        )

    def matches(self, row, where):
        """Reads comparisons with quoted values, joined by AND, OR and brackets, and no more."""
        def answer(found):
            column, test, value = found.groups()
            have = row.get(column)
            return str(have is not None
                       and TESTS[test](server_key(column, have), server_key(column, value)))

        logic = COMPARISON.sub(answer, where)
        if not re.fullmatch(r"(?:True|False|AND|OR|[() ])+", logic):
            raise AssertionError(f"the stand-in can't read: {where}")
        return eval(logic.replace("AND", "and").replace("OR", "or"))


class Killed(Exception):
    """Stands in for the run being stopped from outside."""


class Printed(io.StringIO):
    """Also keeps what had been flushed: a run that is killed shows no more than that."""

    flushed = ""

    def flush(self):
        super().flush()
        self.flushed = self.getvalue()


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.city = FakeCity()
        patch = mock.patch.object(la.CLIENT, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)

    def load(self, *more, since="2025-12-30", today=date(2026, 1, 5)):
        """Run the loader as the command line would. Returns what it printed."""
        self.city.asked.clear()
        argv = ["los_angeles.py", "--since", since, "--pipeline", "la_test",
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state"),
                *more]
        self.printed = Printed()  # still there to read if the run raises
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(self.printed):
            la.main(today=today)
        return self.printed.getvalue()

    def questions(self, dataset):
        return [params["$where"] for asked, params in self.city.asked if asked == dataset]

    def table_folder(self, table="requests"):
        return self.folder / "raw" / "los_angeles" / table

    def raw_files(self, table="requests"):
        return f"read_parquet('{self.table_folder(table)}/*.parquet', union_by_name=true)"

    def saved(self, columns, table="requests"):
        if not list(self.table_folder(table).glob("*.parquet")):
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files(table)} order by all").fetchall()

    def column_types(self, table="requests"):
        described = duckdb.sql(f"describe select * from {self.raw_files(table)}").fetchall()
        return {row[0]: row[1] for row in described}

    def report(self, requests_rows=None, old_requests_rows=None):
        """The lines that say how many rows went where, for the systems that were loaded."""
        counts = {"requests": requests_rows, "old_requests": old_requests_rows}
        return "".join(
            f"{count} rows loaded into {self.table_folder(table)}\n"
            for table, count in counts.items() if count is not None
        )

    def test_first_load_asks_for_and_saves_only_what_we_need(self):
        self.city.rows[NEW_2025] = [
            city_row("00000001", "2025-12-30T23:30:00.000", "2025-12-31T08:00:00.000",
                     status="Closed", closeddate="2025-12-31T08:00:00.000"),
        ]
        self.city.rows[NEW_2026] = [
            {"casenumber": "00000002", "createddate": "2026-01-02T10:00:00.000",
             "systemmodstamp": "2026-01-02T10:00:00.000"},  # no point, among other things
        ]

        printed = self.load()

        for dataset, params in self.city.asked:
            self.assertEqual(
                [c for c in params["$select"].split(",") if c != ":id"],
                ASKED if dataset in NEW_DATASETS else OLD_ASKED,
            )
        types = self.column_types()
        self.assertEqual(set(types), set(SAVED) | {"_dlt_load_id", "_dlt_id"})
        for column in ("createddate", "closeddate", "systemmodstamp"):
            self.assertEqual(types[column], "TIMESTAMP", column)  # no time zone
        for column in ("latitude", "longitude"):
            self.assertEqual(types[column], "DOUBLE", column)
        # Times exactly as sent, so no shift to UTC.
        self.assertEqual(
            self.saved("casenumber, source_dataset, createddate, closeddate, latitude, longitude"),
            [("00000001", NEW_2025, datetime(2025, 12, 30, 23, 30), datetime(2025, 12, 31, 8, 0),
              34.052, -118.244),
             ("00000002", NEW_2026, datetime(2026, 1, 2, 10, 0), None, None, None)],
        )
        self.assertEqual(printed, self.report(2, 0))  # nothing was waiting

    def test_neither_systems_raw_files_hold_what_follows_a_department(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [
            city_row("00000001", day, day, department_name__c="CD05 - Jane Sample"),
            city_row("00000002", day, day, department_name__c="John Placeholder"),
        ]
        self.city.rows[OLD_2025] = [old_row("1-0000000001", day, day, owner="CD05\tPat Example")]

        self.load()

        self.assertEqual(
            self.saved("casenumber, department_name"),
            [("00000001", "CD05"), ("00000002", "Unlisted")],
        )
        self.assertEqual(
            self.saved("srnumber, owner", "old_requests"), [("1-0000000001", "CD05")]
        )

    def test_first_load_goes_month_by_month_from_since_in_each_dataset(self):
        self.load(since="2025-11-28")

        for dataset in (NEW_2026, NEW_2025):
            self.assertEqual(self.questions(dataset), [
                "createddate >= '2025-11-28T00:00:00' AND createddate < '2025-12-01T00:00:00'",
                "createddate >= '2025-12-01T00:00:00' AND createddate < '2026-01-01T00:00:00'",
                "createddate >= '2026-01-01T00:00:00' AND createddate < '2026-01-06T00:00:00'",
            ])

    def test_reads_every_page_without_offset_even_with_ties_at_a_page_break(self):
        # All made and changed in the same second, in no order of number.
        second = "2026-01-02T10:00:00.000"
        numbers = ["00000005", "00000003", "00000001", "00000004", "00000002"]
        self.city.rows[NEW_2026] = [city_row(n, second, second) for n in numbers]
        # The 2025 numbers aren't known to be unique, so a repeated one mustn't lose a row.
        self.city.rows[NEW_2025] = [
            city_row("00000009", "2025-12-31T10:00:00.000", "2025-12-31T10:00:00.000")
        ] * 3

        with mock.patch.object(la, "PAGE_SIZE", 2):
            self.load()

        self.assertEqual(
            [number for (number,) in self.saved("casenumber")],
            ["00000001", "00000002", "00000003", "00000004", "00000005",
             "00000009", "00000009", "00000009"],
        )

    def test_later_loads_ask_each_dataset_for_changes_since_its_own_newest_less_a_day(self):
        self.city.rows[NEW_2025] = [
            city_row("00000001", "2025-12-30T08:00:00.000", "2026-01-02T18:30:00.000"),
        ]
        self.city.rows[NEW_2026] = [
            city_row(f"0000000{n}", "2026-01-02T08:00:00.000", "2026-01-04T07:00:05.000")
            for n in (2, 3, 4)  # changed in the same second, to be read over two pages
        ]
        self.load()

        self.city.rows[NEW_2026][2] = city_row(
            "00000004", "2026-01-02T08:00:00.000", "2026-01-05T09:00:00.000",
            status="Closed", closeddate="2026-01-05T09:00:00.000",
        )
        with mock.patch.object(la, "CHANGES_PAGE_SIZE", 2):
            self.load()

        since = " AND createddate >= '2025-12-30T00:00:00'"
        self.assertEqual(
            self.questions(NEW_2025), ["systemmodstamp >= '2026-01-01T18:30:00'" + since]
        )
        self.assertEqual(
            self.questions(NEW_2026)[0], "systemmodstamp >= '2026-01-03T07:00:05'" + since
        )
        self.assertEqual(len(self.questions(NEW_2026)), 2)  # two pages of changes

        self.load()

        self.assertEqual(
            self.questions(NEW_2025), ["systemmodstamp >= '2026-01-01T18:30:00'" + since]
        )
        self.assertEqual(
            self.questions(NEW_2026), ["systemmodstamp >= '2026-01-04T09:00:00'" + since]
        )
        # Every pull is kept, the old version too.
        self.assertEqual(
            sorted(set(self.saved("casenumber, status"))),
            [("00000001", "New"), ("00000002", "New"), ("00000003", "New"),
             ("00000004", "Closed"), ("00000004", "New")],
        )

    def test_asks_for_changes_in_smaller_pages_than_a_first_load(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", day, day)]

        self.load()

        # The old system's first load goes in small pages too, as its big ones time out.
        self.assertEqual(
            {(dataset in NEW_DATASETS, params["$limit"]) for dataset, params in self.city.asked},
            {(True, 50_000), (False, 10_000)},
        )
        self.load()
        self.assertEqual(
            [params["$limit"] for dataset, params in self.city.asked if dataset == NEW_2026],
            [10_000],
        )

    def test_a_later_load_with_nothing_new_finishes_and_adds_nothing(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", day, day)]
        self.load()
        self.city.rows[NEW_2026] = []

        self.assertEqual(self.load(), self.report(0, 0))
        self.assertEqual(self.load(), self.report(0, 0))
        self.assertEqual(self.saved("casenumber"), [("00000001",)])

    def test_warns_when_no_dataset_covers_the_current_year(self):
        printed = self.load(since="2026-12-01", today=date(2027, 1, 2))

        warnings = [line for line in printed.splitlines() if line.startswith("::warning::")]
        self.assertEqual(len(warnings), 1, printed)
        self.assertIn("new Los Angeles dataset", warnings[0])
        self.assertIn("2027", warnings[0])
        self.assertNotIn("::warning::", self.load(since="2026-12-01", today=date(2026, 12, 28)))

    def test_the_old_system_alone_leaves_the_new_datasets_alone(self):
        self.city.rows[NEW_2026] = [city_row("00000001", "2026-01-02T08:00:00.000")]

        self.load("--system", "old")

        asked = [dataset for dataset, _ in self.city.asked if dataset in (NEW_2025, NEW_2026)]
        self.assertEqual(asked, [])
        self.assertEqual(self.saved("casenumber"), [])

    def test_a_load_that_fails_keeps_the_datasets_already_loaded(self):
        self.city.rows[NEW_2026] = [
            city_row("00000002", "2026-01-02T08:00:00.000", "2026-01-02T08:00:00.000")
        ]
        self.city.down = {NEW_2025: 0}

        with self.assertRaises(PipelineStepFailed):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000002",)])
        self.city.down = {}
        self.load()
        self.assertTrue(self.questions(NEW_2026)[0].startswith("systemmodstamp >= "))

    def test_a_first_load_that_fails_on_a_later_page_saves_none_of_it_and_starts_again(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row(f"0000000{n}", day, day) for n in range(1, 6)]
        self.city.down = {NEW_2026: 2}  # December, then the first of January's three pages

        with mock.patch.object(la, "PAGE_SIZE", 2):
            with self.assertRaises(PipelineStepFailed):
                self.load()
            self.assertEqual(len(self.questions(NEW_2026)), 3)
            self.assertEqual(self.saved("casenumber"), [])
            self.city.down = {}
            self.load()

        self.assertTrue(self.questions(NEW_2026)[0].startswith("createddate >= '2025-12-30"))
        self.assertEqual(
            [number for (number,) in self.saved("casenumber")],
            [f"0000000{n}" for n in range(1, 6)],
        )

    def test_a_later_load_that_fails_on_a_later_page_asks_from_the_same_point_again(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", day, day)]
        self.load()
        self.city.rows[NEW_2026] += [
            city_row(f"0000000{n}", day, f"2026-01-0{n}T08:00:00.000") for n in (3, 4, 5)
        ]
        self.city.down = {NEW_2026: 1}  # the first page of changes, not the second

        with mock.patch.object(la, "CHANGES_PAGE_SIZE", 2):
            with self.assertRaises(PipelineStepFailed):
                self.load()
            self.assertEqual(self.saved("casenumber"), [("00000001",)])
            self.city.down = {}
            self.load()

        self.assertTrue(
            self.questions(NEW_2026)[0].startswith("systemmodstamp >= '2026-01-01T08:00:00'")
        )
        self.assertEqual(
            sorted({number for (number,) in self.saved("casenumber")}),
            ["00000001", "00000003", "00000004", "00000005"],
        )

    def assert_the_next_run_saves_what_was_left_and_still_asks_the_city(self, fail_a_run):
        """`fail_a_run` runs the loader so that it stops after the rows were downloaded."""
        first = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", first, first)]
        self.load()
        self.city.rows[NEW_2026].append(city_row("00000002", first, "2026-01-03T08:00:00.000"))
        fail_a_run()
        self.city.rows[NEW_2026].append(city_row("00000003", first, "2026-01-04T08:00:00.000"))

        printed = self.load()

        # Rows 1 and 2 were left waiting. Its own question then brings all three.
        self.assertEqual(
            printed, "2 rows left by an earlier run were loaded first\n" + self.report(3, 0)
        )
        self.assertTrue(self.questions(NEW_2026), "the city was never asked")
        self.assertEqual(
            sorted({number for (number,) in self.saved("casenumber")}),
            ["00000001", "00000002", "00000003"],
        )
        # dbt reads only Parquet, so nothing may be left in another format.
        files = self.folder.glob("raw/los_angeles/requests/*")
        self.assertEqual({file.suffix for file in files}, {".parquet"})

    def test_after_a_failed_file_write_the_next_run_loads_both(self):
        def fail_a_run():
            full_disk = OSError(28, "No space left on device")
            with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
                # dlt logs each try, which is caught here to keep the test output clean.
                with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_and_still_asks_the_city(fail_a_run)

    def test_after_a_run_stopped_before_normalize_the_next_run_loads_both(self):
        def fail_a_run():
            with mock.patch.object(dlt.Pipeline, "normalize", side_effect=Killed):
                with self.assertRaises(Killed):
                    self.load()

        self.assert_the_next_run_saves_what_was_left_and_still_asks_the_city(fail_a_run)

    def test_rows_left_waiting_are_reported_as_soon_as_they_are_loaded(self):
        first = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", first, first)]
        self.load()
        self.city.rows[NEW_2026].append(city_row("00000002", first, "2026-01-03T08:00:00.000"))
        full_disk = OSError(28, "No space left on device")
        with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
            with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                self.load()
        self.city.down = {NEW_2026: 0}  # the next run loads them, then can't reach the city
        flushed_at_each_question = []

        def get(url, params):
            flushed_at_each_question.append(self.printed.flushed)
            return self.city.get(url, params)

        with mock.patch.object(la.CLIENT, "get", get), self.assertRaises(PipelineStepFailed):
            self.load()

        line = "2 rows left by an earlier run were loaded first\n"
        self.assertEqual((flushed_at_each_question, self.printed.getvalue()), ([line], line))

    def test_a_month_sent_without_a_list_fails_the_load_and_is_asked_for_again(self):
        self.city.rows[NEW_2026] = [
            city_row("00000001", "2025-12-30T08:00:00.000", "2025-12-30T08:00:00.000"),
            city_row("00000002", "2026-01-02T08:00:00.000", "2026-01-02T08:00:00.000"),
        ]
        self.city.no_list = "createddate < '2026-01-01"  # the December question

        with self.assertRaises(PipelineStepFailed):
            self.load()
        self.city.no_list = None
        self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",), ("00000002",)])

    def test_a_request_with_no_change_time_is_still_saved(self):
        self.city.rows[NEW_2026] = [city_row("00000001", "2026-01-02T08:00:00.000")]

        self.load()

        self.assertEqual(self.saved("casenumber, systemmodstamp"), [("00000001", None)])

    def load_old(self):
        return self.load("--system", "old", since="2024-12-30", today=date(2025, 1, 5))

    def test_system_picks_the_datasets_that_are_loaded(self):
        everything = [*NEW_DATASETS, *OLD_DATASETS]
        for more, datasets, report in (
            (["--system", "new"], NEW_DATASETS, self.report(0)),
            (["--system", "old"], OLD_DATASETS, self.report(old_requests_rows=0)),
            (["--system", "both"], everything, self.report(0, 0)),
            ([], everything, self.report(0, 0)),  # both, unless said
        ):
            with self.subTest(more):
                printed = self.load(*more)
                self.assertEqual({dataset for dataset, _ in self.city.asked}, set(datasets))
                self.assertEqual(printed, report)

    def test_old_system_asks_for_and_saves_only_what_we_need(self):
        self.city.rows[OLD_2024] = [
            old_row("1-0000000001", "2024-12-31T23:30:00.000", "2025-01-01T08:00:00.000",
                    status="Closed", closeddate="2025-01-01T08:00:00.000"),
        ]
        self.city.rows[OLD_2025] = [
            {"srnumber": "1-0000000002", "createddate": "2025-01-02T10:00:00.000",
             "updateddate": "2025-01-02T10:00:00.000"},  # no point, among other things
        ]

        printed = self.load_old()

        for _, params in self.city.asked:
            self.assertEqual([c for c in params["$select"].split(",") if c != ":id"], OLD_ASKED)
        types = self.column_types("old_requests")
        self.assertEqual(set(types), set(OLD_SAVED) | {"_dlt_load_id", "_dlt_id"})
        for column in ("createddate", "closeddate", "updateddate"):
            self.assertEqual(types[column], "TIMESTAMP", column)  # no time zone
        for column in ("latitude", "longitude"):
            self.assertEqual(types[column], "DOUBLE", column)
        for column in ("srnumber", "status", "requesttype", "owner", "ncname", "cd"):
            self.assertEqual(types[column], "VARCHAR", column)
        # Times exactly as sent, so no shift to UTC.
        self.assertEqual(
            self.saved("srnumber, source_dataset, createddate, closeddate, latitude, longitude",
                       "old_requests"),
            [("1-0000000001", OLD_2024, datetime(2024, 12, 31, 23, 30),
              datetime(2025, 1, 1, 8, 0), 34.027, -118.268),
             ("1-0000000002", OLD_2025, datetime(2025, 1, 2, 10, 0), None, None, None)],
        )
        self.assertEqual(printed, self.report(old_requests_rows=2))
        self.assertEqual(self.saved("casenumber"), [])  # nothing in the new system's table

    def test_old_system_first_load_goes_month_by_month_from_since_in_each_dataset(self):
        self.load_old()

        for dataset in OLD_DATASETS:
            self.assertEqual(self.questions(dataset), [
                "createddate >= '2024-12-30T00:00:00' AND createddate < '2025-01-01T00:00:00'",
                "createddate >= '2025-01-01T00:00:00' AND createddate < '2025-01-06T00:00:00'",
            ])

    def test_reads_every_page_of_the_old_system_even_with_ties_at_a_page_break(self):
        second = "2025-01-02T10:00:00.000"
        numbers = [f"1-000000000{n}" for n in (5, 3, 1, 4, 2)]
        self.city.rows[OLD_2025] = [old_row(n, second, second) for n in numbers]

        with mock.patch.object(la, "OLD_PAGE_SIZE", 2):
            self.load_old()

        self.assertEqual(
            [number for (number,) in self.saved("srnumber", "old_requests")], sorted(numbers)
        )
        asked = [params for dataset, params in self.city.asked if dataset == OLD_2025]
        self.assertEqual(len(asked), 4)  # December, then three pages of January
        self.assertEqual({params["$order"] for params in asked}, {"createddate, srnumber, :id"})

    def test_old_system_later_loads_ask_for_changes_since_each_datasets_own_newest(self):
        self.city.rows[OLD_2024] = [
            old_row("1-0000000001", "2024-12-30T08:00:00.000", "2025-01-02T18:30:00.000"),
        ]
        self.city.rows[OLD_2025] = [
            old_row("1-0000000002", "2025-01-02T08:00:00.000", "2025-01-04T07:00:05.000"),
        ]
        self.load_old()
        self.city.rows[OLD_2025] = [
            old_row("1-0000000002", "2025-01-02T08:00:00.000", "2025-01-05T09:00:00.000",
                    status="Closed", closeddate="2025-01-05T09:00:00.000"),
        ]

        self.load_old()

        since = " AND createddate >= '2024-12-30T00:00:00'"
        self.assertEqual(self.questions(OLD_2024), ["updateddate >= '2025-01-01T18:30:00'" + since])
        self.assertEqual(self.questions(OLD_2025), ["updateddate >= '2025-01-03T07:00:05'" + since])
        self.assertEqual({params["$limit"] for _, params in self.city.asked}, {10_000})

        self.load_old()

        self.assertEqual(self.questions(OLD_2025), ["updateddate >= '2025-01-04T09:00:00'" + since])
        # Every pull is kept, the older version too.
        self.assertEqual(
            sorted(set(self.saved("srnumber, status", "old_requests"))),
            [("1-0000000001", "Open"), ("1-0000000002", "Closed"), ("1-0000000002", "Open")],
        )

    def test_old_rows_left_waiting_are_counted_too(self):
        day = "2025-01-02T08:00:00.000"
        self.city.rows[OLD_2025] = [old_row("1-0000000001", day, day)]
        self.load_old()
        self.city.rows[OLD_2025].append(old_row("1-0000000002", day, "2025-01-03T08:00:00.000"))
        full_disk = OSError(28, "No space left on device")
        with mock.patch.object(LocalFileSystem, "put_file", side_effect=full_disk):
            with self.assertLogs("dlt", level="ERROR"), self.assertRaises(PipelineStepFailed):
                self.load_old()

        printed = self.load_old()

        self.assertEqual(
            printed,
            "2 rows left by an earlier run were loaded first\n" + self.report(old_requests_rows=2),
        )

    def test_a_failure_in_the_old_system_keeps_and_reports_the_new_one(self):
        day = "2026-01-02T08:00:00.000"
        self.city.rows[NEW_2026] = [city_row("00000001", day, day)]
        self.city.down = {OLD_2025: 0}

        with self.assertRaises(PipelineStepFailed):
            self.load()

        self.assertEqual(self.saved("casenumber"), [("00000001",)])
        self.assertEqual(self.printed.flushed, self.report(1))

    def test_each_dataset_keeps_its_bookmark_under_the_same_name(self):
        """A renamed resource would lose its bookmark and load two years again."""
        day = "2026-01-02T08:00:00.000"
        for number, dataset in enumerate(NEW_DATASETS, 1):
            self.city.rows[dataset] = [city_row(f"0000000{number}", day, day)]
        for number, dataset in enumerate(OLD_DATASETS, 3):
            self.city.rows[dataset] = [old_row(f"1-000000000{number}", day, day)]

        self.load()

        state = json.loads((self.folder / "state" / "la_test" / "state.json").read_text())
        self.assertEqual(
            set(state["sources"]["la_test"]["resources"]),
            {"requests_2cy6_i7zn", "requests_73a2_6ar5",
             "old_requests_h73f_gn57", "old_requests_b7dx_7gc3"},
        )


class Patience(unittest.TestCase):
    """The loader's real client, over a stand-in connection."""

    def test_waits_at_least_three_minutes_and_keeps_asking_a_busy_city(self):
        statuses = [503] * 6 + [200]
        timeouts = []

        def send(adapter, request, timeout=None, **more):
            timeouts.append(timeout)
            reply = requests.Response()
            reply.status_code, reply._content = statuses.pop(0), b"[]"
            reply.request, reply.url = request, request.url
            return reply

        with mock.patch.object(HTTPAdapter, "send", send), mock.patch("time.sleep") as sleep:
            rows = la.CLIENT.get(la.URL.format(NEW_2026), params={"$limit": 1}).json()

        self.assertEqual((rows, len(timeouts)), ([], 7))
        self.assertGreaterEqual(min(timeouts), 180)
        # Six waits, growing, and several minutes in all.
        waits = [call.args[0] for call in sleep.call_args_list]
        self.assertEqual(waits, sorted(waits))
        self.assertGreaterEqual(sum(waits), 180)

    def connection(self, replies):
        """A connection that gives these in turn: the body of a 200 reply, a (status, body) pair
        with headers if wanted, or an error raised while reading a reply. Also returns the list
        of requests it got.
        """
        asked = []

        def send(adapter, request, **more):
            asked.append(request.url)
            answer = replies.pop(0)
            if isinstance(answer, Exception):
                raise answer
            reply = requests.Response()
            status, body, *headers = answer if isinstance(answer, tuple) else (200, answer)
            reply.status_code, reply._content = status, body
            reply.headers.update(*headers)
            reply.request, reply.url = request, request.url
            return reply

        return mock.patch.object(HTTPAdapter, "send", send), asked

    def test_asks_again_when_a_reply_holds_no_list_of_rows(self):
        send, asked = self.connection([
            b"{}",
            b'""',
            (202, b"{}"),  # the city is still working on it
            (202, b"[]"),
            b'[{"casenumber": "00000001"}]',
        ])

        with send, mock.patch("time.sleep") as sleep:
            rows = la.fetch(NEW_2026, {"$limit": 1})

        self.assertEqual(rows, [{"casenumber": "00000001"}])
        self.assertEqual((len(asked), sleep.call_count), (5, 4))

    def test_gives_up_on_a_reply_that_never_holds_a_list_of_rows(self):
        for reply in (b"{}", (202, b"[]")):
            with self.subTest(reply):
                send, asked = self.connection([reply] * 8)

                with send, mock.patch("time.sleep"):
                    with self.assertRaisesRegex(RuntimeError, "no list of rows"):
                        la.fetch(NEW_2026, {"$limit": 1})

                self.assertEqual(len(asked), 8)

    def test_the_error_says_how_the_reply_came_and_shows_none_of_it(self):
        """GitHub Actions logs are public, and a reply can hold names. This one is made up."""
        body = b'{"message": "Jane Sample, 1 Example St"}'
        for reply, came in (
            ((200, body, {"Content-Type": "application/json"}), "HTTP 200, application/json"),
            ((202, body), "HTTP 202, no content type"),
        ):
            with self.subTest(came):
                send, _ = self.connection([reply] * 8)

                with send, mock.patch("time.sleep"), self.assertRaises(RuntimeError) as raised:
                    la.fetch(NEW_2026, {"$limit": 1})

                self.assertEqual(str(raised.exception), f"The city sent no list of rows: {came}")

    def test_does_not_ask_again_after_a_refusal_that_will_not_pass(self):
        send, asked = self.connection([(400, b"<html>Bad request</html>")])

        with send, mock.patch("time.sleep"):
            with self.assertRaises(requests.HTTPError):
                la.fetch(NEW_2026, {"$limit": 1})

        self.assertEqual(len(asked), 1)

    def test_asks_again_when_a_reply_is_cut_off_not_json_or_garbled(self):
        send, asked = self.connection([
            b'[{"casenumber": "0000',  # cut off
            b"<html>Service busy</html>",
            requests.exceptions.ContentDecodingError("the compressed reply is garbled"),
            b'[{"casenumber": "00000001"}]',
        ])

        with send, mock.patch("time.sleep") as sleep:
            rows = la.fetch(NEW_2026, {"$limit": 1})

        self.assertEqual(rows, [{"casenumber": "00000001"}])
        self.assertEqual((len(asked), sleep.call_count), (4, 3))

    def test_gives_up_on_a_reply_that_stays_unreadable(self):
        send, asked = self.connection([b'[{"casenumber": "0000'] * 8)

        with send, mock.patch("time.sleep"):
            with self.assertRaises(requests.exceptions.JSONDecodeError):
                la.fetch(NEW_2026, {"$limit": 1})

        self.assertEqual(len(asked), 8)


class CleanRow(unittest.TestCase):
    def clean(self, row):
        return la.clean_row(row, la.NEW, NEW_2026)

    def test_keeps_only_our_columns_under_our_names_and_says_where_they_came_from(self):
        cleaned = self.clean(city_row("00000001", "2026-12-15T08:00:00.000"))

        self.assertEqual(set(cleaned), set(SAVED))
        self.assertEqual(
            (cleaned["casenumber"], cleaned["department_name"], cleaned["council_district"],
             cleaned["neighborhood_council"], cleaned["source_dataset"]),
            ("00000001", "BSS", "13", "SILVER LAKE NC", NEW_2026),
        )

    def test_times_become_datetimes_with_no_zone(self):
        cleaned = self.clean(city_row("1", "2026-12-15T23:30:00.000", "2026-12-16T08:00:01.000"))

        self.assertEqual(cleaned["createddate"], datetime(2026, 12, 15, 23, 30))
        self.assertEqual(cleaned["systemmodstamp"], datetime(2026, 12, 16, 8, 0, 1))
        self.assertIsNone(cleaned["createddate"].tzinfo)
        self.assertIsNone(cleaned["closeddate"])

    def test_rounds_the_point_to_about_100_metres(self):
        cleaned = self.clean(city_row("1", "2026-12-15T08:00:00.000"))

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (34.052, -118.244))

    def test_a_missing_point_stays_empty(self):
        cleaned = self.clean({"casenumber": "1"})

        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (None, None))

    def test_the_old_systems_columns_keep_the_citys_names(self):
        row = old_row("1-0000000001", "2025-01-02T23:30:00.000", "2025-01-03T08:00:01.000")

        cleaned = la.clean_row(row, la.OLD, OLD_2025)

        self.assertEqual(set(cleaned), set(OLD_SAVED))
        self.assertEqual(
            (cleaned["srnumber"], cleaned["requesttype"], cleaned["owner"], cleaned["ncname"],
             cleaned["cd"], cleaned["source_dataset"]),
            ("1-0000000001", "Bulky Items", "LASAN", "South Central", "9", OLD_2025),
        )
        self.assertEqual(cleaned["createddate"], datetime(2025, 1, 2, 23, 30))
        self.assertEqual(cleaned["updateddate"], datetime(2025, 1, 3, 8, 0, 1))
        self.assertIsNone(cleaned["updateddate"].tzinfo)
        self.assertIsNone(cleaned["closeddate"])
        self.assertEqual((cleaned["latitude"], cleaned["longitude"]), (34.027, -118.268))


class Departments(unittest.TestCase):
    """The city's department can name a person, so only a spelling that la_departments.csv lists
    is saved. Every name here is made up.
    """

    def saved(self, written):
        row = city_row("00000001", "2026-01-02T08:00:00.000", department_name__c=written)
        return la.clean_row(row, la.NEW, NEW_2026)["department_name"]

    def test_drops_what_follows_the_department(self):
        for written, saved in (
            ("CD05 - Jane Sample", "CD05"),  # a council office, then a person
            ("CD7\tJohn Placeholder", "CD7"),
            ("CD13 - Pat Example - Field Team", "CD13"),
            ("  LADOT - Sample Team ", "LADOT"),
            ("Airports, LAWA\t- Jane Sample", "Airports, LAWA"),
        ):
            with self.subTest(written=written):
                self.assertEqual(self.saved(written), saved)

    def test_saves_anything_the_list_does_not_have_as_unlisted(self):
        for written in (
            "Jane Sample",  # a name and nothing else
            "Jane Sample - CD05",  # a name first
            "CD05 Jane Sample",  # nothing to cut at
            "CD05-Jane Sample",  # a dash without spaces is no place to cut
            "bss",  # the model matches case exactly
            "BSS\n",  # and doesn't trim line breaks
            "Harbor Bureau",  # a department that is new to the list
        ):
            with self.subTest(written=written):
                self.assertEqual(self.saved(written), "Unlisted")

    def test_an_empty_department_stays_empty(self):
        # Not Unlisted: the warning about new departments would count every one of them.
        for written in ("", "   ", " - Jane Sample", "\tJane Sample"):
            with self.subTest(written=written):
                self.assertEqual(self.saved(written), "")
        self.assertIsNone(self.saved(None))
        self.assertIsNone(la.clean_row({"casenumber": "1"}, la.NEW, NEW_2026)["department_name"])

    def test_cuts_the_old_systems_owner_the_same_way(self):
        for written, saved in (("CD05 - Jane Sample", "CD05"), ("Jane Sample", "Unlisted")):
            with self.subTest(written=written):
                row = old_row("1-0000000001", "2025-01-02T08:00:00.000", owner=written)
                self.assertEqual(la.clean_row(row, la.OLD, OLD_2025)["owner"], saved)

    def test_keeps_every_spelling_la_departments_lists(self):
        with open(SEED, newline="", encoding="utf-8") as seed:
            spellings = [row["spelling"] for row in csv.DictReader(seed)]
        self.assertIn("Airports, LAWA", spellings)  # in quotes in the file, for its comma
        for spelling in spellings:
            with self.subTest(spelling=spelling):
                self.assertEqual(self.saved(spelling), spelling)
                self.assertEqual(self.saved(f"{spelling} - Jane Sample"), spelling)

    def test_the_staging_model_reads_the_same_department_from_what_is_saved(self):
        """Asks the model's own macro, so a change on either side shows here. The warning about
        new departments has to count the same values too.
        """
        spaces = ["", " ", "\u00a0", "\u2003", "\u3000", "\t", "\n", "\r", "\u2028", "\u200b", "\ufeff"]
        values = [None] + [
            f"{before}{word}{after}{rest}"
            for before in spaces
            for word in ("BSS", "CD05", "Airports, LAWA", "bss", "Jane Sample", "")
            for after in spaces
            for rest in ("", " - Pat Example", "-Pat Example", " -Pat Example", "- Pat Example")
        ]
        macro = (TRANSFORM / "macros" / "la_department_spelling.sql").read_text()
        template = jinja2.Environment().from_string(macro + "{{ la_department_spelling(column) }}")
        written, saved = (template.render(column=f"t.{name}").strip() for name in ("written", "saved"))

        with duckdb.connect() as database:
            database.execute(
                "create table listed as select * from read_csv(?, header = true, all_varchar = true)",
                [str(SEED)],
            )
            database.execute(
                "create table tried as select unnest(?) as written, unnest(?) as saved",
                [values, [self.saved(value) for value in values]],
            )
            differ = database.execute(f"""
                select t.written
                from tried as t
                left join listed as a on a.spelling = {written}
                left join listed as b on b.spelling = {saved}
                where a.department is distinct from b.department
                   or coalesce({written} <> '' and a.department is null, false)
                      <> coalesce({saved} <> '' and b.department is null, false)
                limit 5
            """).fetchall()

        self.assertEqual(differ, [])


if __name__ == "__main__":
    unittest.main()
