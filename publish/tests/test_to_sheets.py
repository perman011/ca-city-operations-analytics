"""Tests for the Google Sheets publisher. No network: a stand-in answers for Google."""

import contextlib
import inspect
import io
import json
import os
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import duckdb
import google.auth.exceptions
import gspread
import requests
from gspread.utils import a1_to_rowcol

from publish import to_sheets

# Every variable the script reads. Cleared for each test, so a real ID can't get in.
VARIABLES = (
    "GOOGLE_SERVICE_ACCOUNT_FILE",
    "SHEET_ID_DAILY",
    "SHEET_ID_MAP",
    "SHEET_ID_RESPONSE",
    "SHEET_ID_WEATHER",
)


def reply(status, body=None):
    """A reply as requests hands it over. An error carries Google's JSON unless given a body."""
    response = requests.Response()
    response.status_code = status
    if body is None:
        error = {"code": status, "message": "SECRET words", "status": "ERROR"}
        body = json.dumps({"error": error} if status >= 400 else {}).encode()
    response._content = body
    return response


class Network:
    """A stand-in for the network: answers each request with the next reply, or raises it."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.requests = []

    def request(self, method, url, **sent):
        self.requests.append(sent)
        answer = self.replies.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def like_gspread(method):
    """Refuse a call that the real worksheet method would refuse."""
    real = inspect.signature(getattr(gspread.Worksheet, method.__name__))

    def checked(self, *args, **kwargs):
        real.bind(self, *args, **kwargs)
        return method(self, *args, **kwargs)

    return checked


class FakeWorksheet:
    """A first tab kept in memory. It starts at the size of a new Google Sheet."""

    def __init__(self, sheet_id, log):
        self.sheet_id, self.log = sheet_id, log
        self.rows, self.cols = 1000, 26
        self.cells = {}

    @like_gspread
    def resize(self, rows=None, cols=None):
        self.log.append((self.sheet_id, "resize", rows, cols))
        self.rows, self.cols = rows or self.rows, cols or self.cols
        assert self.rows * self.cols <= 10_000_000, "Google allows 10,000,000 cells"
        self.cells = {
            (row, col): value for (row, col), value in self.cells.items()
            if row <= self.rows and col <= self.cols
        }

    @like_gspread
    def clear(self):
        self.log.append((self.sheet_id, "clear"))
        self.cells = {}

    @like_gspread
    def update(self, values, range_name=None, value_input_option=None):
        # What gspread's request would carry: a Decimal or a date fails here, as it would there.
        values = json.loads(json.dumps(values, allow_nan=False))
        first, last = (a1_to_rowcol(corner) for corner in range_name.split(":"))
        assert last[0] <= self.rows and last[1] <= self.cols, f"{range_name} is outside the grid"
        assert len(values) <= last[0] - first[0] + 1, f"too many rows for {range_name}"
        for i, row in enumerate(values):
            assert len(row) <= last[1] - first[1] + 1, f"too many columns for {range_name}"
            for j, value in enumerate(row):
                self.cells[first[0] + i, first[1] + j] = value
        self.log.append((self.sheet_id, "update", range_name, len(values), value_input_option))

    def written(self):
        """The rows as far as anything was written. None is a cell nothing was written to."""
        last_row = max((row for row, _ in self.cells), default=0)
        last_col = max((col for _, col in self.cells), default=0)
        return [
            [self.cells.get((row, col)) for col in range(1, last_col + 1)]
            for row in range(1, last_row + 1)
        ]


class FakeClient:
    def __init__(self):
        self.log = []
        self.sheets = {}
        self.refusals = {}  # sheet ID: the HTTP status Google would answer with

    def sheet(self, sheet_id):
        return self.sheets.setdefault(sheet_id, FakeWorksheet(sheet_id, self.log))

    def open_by_key(self, key):
        self.log.append((key, "open"))
        if key in self.refusals:
            # gspread's own open_by_key, so the error raised is the one it really raises.
            network = Network(reply(self.refusals[key]))
            gspread.Client(auth=None, session=network).open_by_key(key)
        return types.SimpleNamespace(sheet1=self.sheet(key))


class Publishes(unittest.TestCase):
    """The real script against a real database file, with Google replaced."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.database = self.folder / "city_ops.duckdb"
        self.key_file = self.folder / "key.json"
        self.key_file.write_text("{}")

        environment = mock.patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        for name in VARIABLES:
            os.environ.pop(name, None)

        self.client = FakeClient()
        patch = mock.patch.object(gspread, "service_account", autospec=True, return_value=self.client)
        self.sign_in = patch.start()
        self.addCleanup(patch.stop)

    def set_variables(self, *names):
        """Set the key file, and an ID for each named sheet: SHEET_ID_DAILY gets "daily-id"."""
        os.environ["GOOGLE_SERVICE_ACCOUNT_FILE"] = str(self.key_file)
        for name in names:
            os.environ[f"SHEET_ID_{name}"] = f"{name.lower()}-id"

    def build(self, *statements):
        with duckdb.connect(str(self.database)) as connection:
            connection.execute("create schema if not exists gold")
            for statement in statements:
                connection.execute(statement)

    def run_script(self, argv=None):
        """Run it as the command line would, on the test database. Returns what it printed."""
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            to_sheets.main(["--database", str(self.database)] if argv is None else argv)
        return printed.getvalue()

    def stopped(self, argv=None):
        """Run it, expecting it to give up. Returns its message and what it printed first."""
        printed = io.StringIO()
        with self.assertRaises(SystemExit) as stop, \
                contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            to_sheets.main(["--database", str(self.database)] if argv is None else argv)
        return str(stop.exception.code), printed.getvalue()

    def calls(self):
        """The range and the number of rows of every write of values."""
        return [(entry[2], entry[3]) for entry in self.client.log if entry[1] == "update"]

    def writes(self):
        """Every change made to any sheet."""
        return [entry for entry in self.client.log if entry[1] != "open"]

    def test_without_a_key_file_variable_it_stops_before_doing_anything(self):
        os.environ["SHEET_ID_DAILY"] = "daily-id"
        for unset in (None, ""):  # GitHub passes an unset variable as ""
            with self.subTest(value=unset):
                if unset is not None:
                    os.environ["GOOGLE_SERVICE_ACCOUNT_FILE"] = unset

                # There is no database here: reading it would end in a different message.
                message, printed = self.stopped()

                self.assertIn("GOOGLE_SERVICE_ACCOUNT_FILE", message)
                self.assertEqual(printed, "")
                self.sign_in.assert_not_called()

    def test_a_key_file_variable_that_names_no_file_is_never_printed(self):
        os.environ["SHEET_ID_DAILY"] = "daily-id"
        # A wrong path, and the key itself put where the path belongs: too long for a file name.
        for value in (str(self.folder / "SECRET.json"), '{"private_key": "SECRET' + "x" * 2000 + '"}'):
            with self.subTest(length=len(value)):
                os.environ["GOOGLE_SERVICE_ACCOUNT_FILE"] = value

                message, printed = self.stopped()

                self.assertIn("GOOGLE_SERVICE_ACCOUNT_FILE", message)
                self.assertNotIn("SECRET", message + printed)
                self.sign_in.assert_not_called()

    def test_a_key_file_that_can_not_be_used_is_reported_without_the_library_s_words(self):
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY")
        self.sign_in.side_effect = ValueError("could not read SECRET")

        message, printed = self.stopped()

        self.assertIn("GOOGLE_SERVICE_ACCOUNT_FILE", message)
        self.assertNotIn("SECRET", message + printed)
        self.assertEqual(self.writes(), [])

    def test_without_database_given_it_reads_data_city_ops_under_the_current_folder(self):
        (self.folder / "data").mkdir()
        self.database = self.folder / "data" / "city_ops.duckdb"
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY")

        with contextlib.chdir(self.folder):
            self.run_script([])

        self.assertEqual(self.client.sheet("daily-id").written(), [["request_count"], [1]])

    def test_the_database_is_opened_read_only(self):
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY")

        # DuckDB lets one process open a file only one way: opening it to write fails here.
        with duckdb.connect(str(self.database), read_only=True):
            self.run_script()

        self.assertEqual(self.client.sheet("daily-id").written(), [["request_count"], [1]])

    def test_a_database_that_is_not_there_stops_the_run_and_is_not_created(self):
        self.set_variables("DAILY")

        message, _ = self.stopped()

        self.assertIn(str(self.database), message)
        self.assertFalse(self.database.exists())
        self.sign_in.assert_not_called()

    def test_each_table_arrives_with_a_header_in_its_own_sheet(self):
        self.build(
            "create table gold.fct_daily_city_operations as from (values "
            "('san_francisco', 'Graffiti', 4), ('long_beach', 'Potholes', 7)) "
            "t(city_id, complaint_type, request_count)",
            "create table gold.fct_request_map as from (values ('san_francisco', 'Mission', 2)) "
            "t(city_id, neighborhood, request_count)",
            "create table gold.fct_response_times as from (values ('sacramento', 'Two years', 3)) "
            "t(city_id, period, finished_count)",
            "create table gold.fct_daily_weather as from (values ('los_angeles', 'Los Angeles', 0)) "
            "t(city_id, city_name, request_count)",
        )
        self.set_variables("DAILY", "MAP", "RESPONSE", "WEATHER")

        printed = self.run_script()

        for table in ("fct_daily_city_operations", "fct_request_map",
                      "fct_response_times", "fct_daily_weather"):
            self.assertIn(table, printed)  # so a log shows what was sent
        self.assertEqual(
            {sheet_id: sheet.written() for sheet_id, sheet in self.client.sheets.items()},
            {
                "daily-id": [
                    ["city_id", "complaint_type", "request_count"],
                    ["san_francisco", "Graffiti", 4],
                    ["long_beach", "Potholes", 7],
                ],
                "map-id": [
                    ["city_id", "neighborhood", "request_count"],
                    ["san_francisco", "Mission", 2],
                ],
                "response-id": [
                    ["city_id", "period", "finished_count"],
                    ["sacramento", "Two years", 3],
                ],
                "weather-id": [
                    ["city_id", "city_name", "request_count"],
                    ["los_angeles", "Los Angeles", 0],
                ],
            },
        )
        self.assertEqual(self.sign_in.call_args.kwargs["filename"], str(self.key_file))
        # The client that waits and tries again, not gspread's own.
        self.assertIs(
            self.sign_in.call_args.kwargs.get("http_client"),
            getattr(to_sheets, "RetryingHTTPClient", "no RetryingHTTPClient"),
        )
        # Sheets and nothing else: left out, gspread would ask for all of Drive too.
        self.assertEqual(
            self.sign_in.call_args.kwargs.get("scopes"),
            ["https://www.googleapis.com/auth/spreadsheets"],
        )

    def test_a_table_with_no_sheet_id_is_skipped_with_one_line(self):
        # Only this table exists, as before the weather is built: a skipped one isn't read.
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY")
        os.environ["SHEET_ID_MAP"] = ""  # GitHub passes an unset variable as ""

        printed = self.run_script().splitlines()

        for name in ("MAP", "RESPONSE", "WEATHER"):
            self.assertEqual(len([line for line in printed if f"SHEET_ID_{name}" in line]), 1, name)
        self.assertEqual(list(self.client.sheets), ["daily-id"])
        self.assertEqual(self.client.sheet("daily-id").written(), [["request_count"], [1]])

    def test_values_arrive_as_the_sheet_should_show_them(self):
        self.build(
            "create table gold.fct_daily_city_operations (date_day date, updated_at timestamp, "
            "response_hours_total decimal(38, 2), longitude decimal(8, 3), is_open boolean, "
            "request_count bigint, district integer, complaint_type varchar)",
            "insert into gold.fct_daily_city_operations values "
            "('2026-12-15', '2026-12-15 08:30:05', 6.50, -122.441, true, 4, null, '=1+1'), "
            "(null, null, null, null, false, 0, 6, '007')",
        )
        self.set_variables("DAILY")

        self.run_script()

        # Compared as JSON text, so 1, 1.0, true and "1" can't pass for one another.
        self.assertEqual(
            [json.dumps(row) for row in self.client.sheet("daily-id").written()[1:]],
            [
                '["2026-12-15", "2026-12-15T08:30:05", 6.5, -122.441, true, 4, "", "=1+1"]',
                '["", "", "", "", false, 0, 6, "007"]',
            ],
        )
        # Stored as sent, so text that looks like a formula or a number stays text.
        self.assertEqual({entry[-1] for entry in self.client.log if entry[1] == "update"}, {"RAW"})

    def test_the_first_tab_is_resized_to_fit_cleared_and_only_then_filled(self):
        self.build(
            "create table gold.fct_daily_city_operations as "
            "from (values ('sacramento', 1), ('long_beach', 2)) t(city_id, request_count)"
        )
        self.set_variables("DAILY")
        tab = self.client.sheet("daily-id")
        tab.cells = {(1, 1): "yesterday", (900, 20): "yesterday"}

        self.run_script()

        self.assertEqual((tab.rows, tab.cols), (3, 2))  # the header and two rows
        self.assertEqual([entry[1] for entry in self.client.log], ["open", "resize", "clear", "update"])
        self.assertEqual(
            tab.written(), [["city_id", "request_count"], ["sacramento", 1], ["long_beach", 2]]
        )

    def test_rows_go_in_calls_of_at_most_5000_and_none_are_lost(self):
        self.build(
            "create table gold.fct_daily_city_operations as "
            "select range as n, 'x' as letter from range(12000)"
        )
        self.set_variables("DAILY")

        self.run_script()

        self.assertEqual(
            self.calls(),
            [("A1:B5000", 5000), ("A5001:B10000", 5000), ("A10001:B12001", 2001)],
        )
        self.assertEqual(
            self.client.sheet("daily-id").written(),
            [["n", "letter"]] + [[n, "x"] for n in range(12000)],
        )

    def test_the_header_counts_toward_the_5000(self):
        self.set_variables("DAILY")
        for data_rows, expected in (
            (4999, [("A1:A5000", 5000)]),
            (5000, [("A1:A5000", 5000), ("A5001:A5001", 1)]),
        ):
            with self.subTest(data_rows=data_rows):
                self.build(
                    "create or replace table gold.fct_daily_city_operations as "
                    f"select range as n from range({data_rows})"
                )
                self.client.log.clear()

                self.run_script()

                self.assertEqual(self.calls(), expected)

    def test_an_empty_table_stops_the_run_so_it_cannot_replace_a_good_sheet(self):
        self.build(
            "create table gold.fct_daily_city_operations as select 1 as request_count",
            "create table gold.fct_request_map as select 1 as request_count where false",
        )
        self.set_variables("DAILY", "MAP")

        message, _ = self.stopped()

        self.assertIn("gold.fct_request_map", message)
        self.assertEqual(self.writes(), [])

    def test_a_table_over_the_cell_limit_stops_the_run_before_anything_is_written(self):
        # 1,000,000 rows x 10 columns is exactly the limit, and the header row goes over it.
        columns = ", ".join(f"range as c{n}" for n in range(10))
        self.build(
            "create table gold.fct_daily_city_operations as select 1 as request_count",
            f"create table gold.fct_daily_weather as select {columns} from range(1000000)",
        )
        self.set_variables("DAILY", "WEATHER")

        message, _ = self.stopped()

        self.assertIn("gold.fct_daily_weather", message)
        self.assertRegex(message, "10,?000,?010")
        self.assertEqual(self.writes(), [])

    def test_a_table_that_just_fits_the_limit_is_sent(self):
        self.build(
            "create table gold.fct_daily_city_operations as "
            "select range as a, range as b, range as c, range as d from range(4)"
        )
        self.set_variables("DAILY")

        with mock.patch.object(to_sheets, "CELL_LIMIT", 20):  # the header and 4 rows x 4
            self.run_script()

        self.assertEqual(self.calls(), [("A1:D5", 5)])
        self.client.log.clear()
        with mock.patch.object(to_sheets, "CELL_LIMIT", 19):
            self.stopped()
        self.assertEqual(self.writes(), [])

    def test_a_sheet_id_for_a_table_that_is_not_built_stops_the_run_before_anything_is_written(self):
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY", "WEATHER")

        message, _ = self.stopped()

        self.assertIn("gold.fct_daily_weather", message)
        self.assertIn("SHEET_ID_WEATHER", message)
        self.assertEqual(self.writes(), [])


    def test_a_write_that_fails_names_the_table_and_status_and_none_of_google_s_words(self):
        self.build("create table gold.fct_daily_city_operations as select 1 as request_count")
        self.set_variables("DAILY")
        for failure, kind, status in (
            (gspread.exceptions.APIError(reply(500)), "APIError", "HTTP 500"),
            (requests.ConnectionError("SECRET address"), "ConnectionError", "no HTTP status"),
        ):
            with self.subTest(kind=kind):
                self.client.sheet("daily-id").update = mock.Mock(side_effect=failure)

                message, printed = self.stopped()

                for part in ("gold.fct_daily_city_operations", kind, status, "incomplete"):
                    self.assertIn(part, message)
                self.assertNotIn("SECRET", message + printed)

    def test_a_sheet_that_cannot_be_opened_names_the_table_and_status(self):
        self.build("create table gold.fct_request_map as select 1 as request_count")
        self.set_variables("MAP")
        for status, kind in ((403, "PermissionError"), (404, "SpreadsheetNotFound")):
            with self.subTest(status=status):
                self.client.refusals = {"map-id": status}

                message, printed = self.stopped()

                for part in ("gold.fct_request_map", kind, f"HTTP {status}"):
                    self.assertIn(part, message)
                self.assertNotIn("SECRET", message + printed)


    def test_a_later_sheet_that_cannot_be_opened_leaves_the_earlier_one_untouched(self):
        self.build(
            "create table gold.fct_daily_city_operations as select 1 as request_count",
            "create table gold.fct_request_map as select 1 as request_count",
        )
        self.set_variables("DAILY", "MAP")
        self.client.refusals = {"map-id": 403}

        message, printed = self.stopped()

        self.assertEqual(self.writes(), [])
        self.assertEqual(printed.count("Sent "), 0)
        self.assertIn("Nothing was sent", message)


class Retries(unittest.TestCase):
    """The script's HTTP client, built by gspread as in a real run. Nothing really sleeps."""

    def setUp(self):
        sleep = mock.patch("time.sleep")
        self.sleep = sleep.start()
        self.addCleanup(sleep.stop)

    def send(self, *replies):
        """Write some values, with the network answering as told. Returns the reply."""
        self.network = Network(*replies)
        client = gspread.Client(auth=None, session=self.network,
                                http_client=to_sheets.RetryingHTTPClient)
        return client.http_client.request("put", "https://sheets.example/", json={"values": [[1]]})

    def waits(self):
        return [call.args[0] for call in self.sleep.call_args_list]

    def test_a_request_over_the_quota_is_sent_again_after_a_wait(self):
        response = self.send(reply(429), reply(200))

        self.assertEqual(response.status_code, 200)
        self.assertEqual([sent["json"] for sent in self.network.requests], [{"values": [[1]]}] * 2)
        self.assertEqual(len(self.waits()), 1)

    def test_a_server_error_whose_body_is_not_json_is_sent_again(self):
        response = self.send(reply(503, b"<html>Service Unavailable</html>"), reply(200))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(self.network.requests), 2)

    def test_a_dropped_connection_and_a_reply_that_never_comes_are_sent_again(self):
        response = self.send(
            requests.ConnectionError("dropped"),
            requests.ReadTimeout("slow"),
            requests.exceptions.ChunkedEncodingError("cut off mid-reply"),
            reply(200),
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(self.network.requests), 4)

    def test_a_connection_dropped_while_signing_in_is_tried_again_too(self):
        # google-auth wraps what requests raises while it fetches the sign-in token.
        response = self.send(google.auth.exceptions.TransportError("dropped"), reply(200))

        self.assertEqual(response.status_code, 200)

    def test_a_timed_out_or_broken_server_is_sent_the_request_again(self):
        for status in (408, 500, 502):
            with self.subTest(status=status):
                self.assertEqual(self.send(reply(status), reply(200)).status_code, 200)

    def test_it_waits_longer_each_time_and_gives_up_after_well_over_a_minute(self):
        with self.assertRaises(gspread.exceptions.APIError):
            self.send(*[reply(503)] * 100)

        waits = self.waits()
        self.assertEqual(len(self.network.requests), len(waits) + 1)
        self.assertLess(len(self.network.requests), 15)
        self.assertGreater(sum(waits), 90)
        self.assertEqual(waits, sorted(waits))
        self.assertLess(max(waits), 66)
        self.assertTrue(any(wait % 1 for wait in waits), "every wait is a whole number: no jitter")

    def test_a_connection_that_never_comes_back_ends_in_the_connection_error(self):
        with self.assertRaises(requests.ConnectionError):
            self.send(*[requests.ConnectionError("down")] * 100)

        self.assertLess(len(self.network.requests), 15)

    def test_a_refusal_is_not_sent_again(self):
        for status in (400, 403, 404):
            with self.subTest(status=status):
                with self.assertRaises(gspread.exceptions.APIError):
                    self.send(reply(status), reply(200))
                self.assertEqual(len(self.network.requests), 1)
        self.sleep.assert_not_called()

    def test_each_request_has_a_time_limit_over_google_s_own_180_seconds(self):
        self.send(reply(200))

        limit = self.network.requests[0]["timeout"]
        self.assertIsNotNone(limit)
        self.assertGreater(limit, 180)
        self.assertLess(limit, 300)


if __name__ == "__main__":
    unittest.main()
