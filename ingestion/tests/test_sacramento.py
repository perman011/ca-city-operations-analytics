"""Tests for the Sacramento loader. No network: a stand-in answers for the city."""

import contextlib
import io
import shutil
import sys
import tempfile
import traceback
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock

import dlt
import duckdb
from dlt.pipeline.exceptions import PipelineStepFailed
from fsspec.implementations.local import LocalFileSystem

from ingestion import sacramento as sac

DATA = Path(__file__).resolve().parents[2] / "data"
LAYER = (
    "https://services5.arcgis.com/54falWtcpty3V47Z/arcgis/rest/services/"
    "SalesForce311_View/FeatureServer/0"
)

# Written out here on purpose: these are the only columns that may be asked for.
ASKED = (
    "OBJECTID,ReferenceNumber,DateCreated,DateClosed,DateUpdated,PublicStatus,"
    "CategoryName,CouncilDistrictNumber,Neighborhood"
)
# And the only ones that may be saved.
SAVED = {
    "reference_number": "VARCHAR",
    "date_created": "TIMESTAMP WITH TIME ZONE",
    "date_closed": "TIMESTAMP WITH TIME ZONE",
    "date_updated": "TIMESTAMP WITH TIME ZONE",
    "public_status": "VARCHAR",
    "category_name": "VARCHAR",
    "council_district_number": "VARCHAR",
    "neighborhood": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
}
DATE_FIELDS = ("DateCreated", "DateClosed", "DateUpdated")
# All that may be said about a reply that failed. The name is made up: none of a reply may show.
NO_LIST = "The city sent no list of features: HTTP 200, application/json"
IN_A_REPLY = "Jane Sample"


def utc(*parts):
    """A UTC instant."""
    return datetime(*parts, tzinfo=timezone.utc)


def ms(moment):
    """A time as the city sends it: milliseconds since 1970, in UTC."""
    return None if moment is None else int(moment.timestamp() * 1000)


def city_row(object_id, made, updated=None, closed=None, point=(-121.404775574, 38.567574785), **more):
    """A row as the city holds it, with columns the loader must never ask for."""
    return {
        "OBJECTID": object_id,
        "ReferenceNumber": f"261215-{object_id}",
        "DateCreated": ms(made),
        "DateClosed": ms(closed),
        "DateUpdated": ms(updated or made),
        "PublicStatus": "NEW",
        "CategoryName": "Streets Street Maintenance",
        "CouncilDistrictNumber": "District 6",
        "Neighborhood": "Sierra Oaks",
        "Address": "1 Example St",
        "CrossStreet": "Other St",
        "point": point,
    } | more


class FakeCity:
    """Stands in for the layer. It filters with the where clause it is sent, orders, pages
    and shapes its replies the way the city does, and takes notes.
    """

    def __init__(self):
        self.rows = []
        self.page_limit = None  # fewer rows a page than asked for, to force more pages
        self.broken = {}  # what to send instead, by the number of the call: {2: {"error": ...}}
        self.asked = []

    def get(self, url, params, timeout):
        self.asked.append((url, params))
        reply = self.broken.get(len(self.asked)) or self.reply(params)
        # Always HTTP 200: that is how the city sends its errors too.
        return mock.Mock(
            status_code=200, headers={"Content-Type": "application/json"},
            **{"json.return_value": reply},
        )

    def reply(self, params):
        # The city allows 2,000 rows a page, or 16,000 with resultType=standard.
        allowed = 16_000 if params.get("resultType") == "standard" else 2_000
        limit = min(params.get("resultRecordCount", allowed), allowed, self.page_limit or allowed)
        matches = self.matching(params["where"], params.get("orderByFields"))
        fields = params["outFields"].split(",")
        features = []
        for row in matches[:limit]:
            feature = {"attributes": {name: row[name] for name in fields}}
            # A row without a point has no geometry key at all.
            if params.get("returnGeometry") == "true" and row["point"]:
                feature["geometry"] = {"x": row["point"][0], "y": row["point"][1]}
            features.append(feature)
        return {
            "objectIdFieldName": "OBJECTID",
            "geometryType": "esriGeometryPoint",
            "spatialReference": {"wkid": params.get("outSR", 102100)},
            "fields": [{"name": name} for name in fields],
            "features": features,
            "exceededTransferLimit": len(matches) > limit,
        }

    def matching(self, where, order):
        """The rows the where clause picks, run as SQL on the UTC times, as the city does."""

        def naive(value):
            if value is None:
                return None
            return datetime.fromtimestamp(value / 1000, timezone.utc).replace(tzinfo=None)

        with duckdb.connect() as database:
            database.execute(
                "create table layer (OBJECTID bigint, DateCreated timestamp,"
                " DateClosed timestamp, DateUpdated timestamp)"
            )
            for row in self.rows:
                database.execute(
                    "insert into layer values (?, ?, ?, ?)",
                    [row["OBJECTID"], *(naive(row[field]) for field in DATE_FIELDS)],
                )
            picked = database.execute(
                f"select OBJECTID from layer where {where} order by {order or 'rowid'}"
            ).fetchall()
        by_id = {row["OBJECTID"]: row for row in self.rows}
        return [by_id[object_id] for (object_id,) in picked]


class Killed(Exception):
    """Stands in for the run being stopped from outside."""


class Clock(datetime):
    """Stands in for the loader's datetime: already the 29th in UTC, still the 28th in California."""

    @classmethod
    def now(cls, tz=None):
        instant = datetime(2026, 12, 29, 3, 0, tzinfo=timezone.utc)
        return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)


class Loads(unittest.TestCase):
    """The real pipeline, run into a temporary folder."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=DATA)
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.city = FakeCity()
        patch = mock.patch.object(sac.requests, "get", self.city.get)
        patch.start()
        self.addCleanup(patch.stop)
        self.waits = []  # the seconds the loader would have slept
        sleep = mock.patch.object(sac, "sleep", self.waits.append)
        sleep.start()
        self.addCleanup(sleep.stop)

    def load(self, since="2026-12-01"):
        """Run the loader as the command line would, always away from the real data.

        Returns what it asked the city, and keeps what it printed in self.printed.
        """
        self.city.asked.clear()
        argv = ["sacramento.py", "--pipeline", "sacramento_test",
                "--raw-dir", str(self.folder / "raw"), "--state-dir", str(self.folder / "state")]
        if since:
            argv += ["--since", since]
        printed = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(printed):
            sac.main()
        self.printed = printed.getvalue()
        return [params["where"] for _, params in self.city.asked]

    def raw_files(self):
        folder = self.folder / "raw" / "sacramento" / "requests"
        return f"read_parquet('{folder}/*.parquet', union_by_name=true)"

    def saved(self, columns):
        if not list(self.folder.glob("raw/sacramento/requests/*.parquet")):
            return []
        return duckdb.sql(f"select {columns} from {self.raw_files()} order by all").fetchall()

    def assert_saved_columns_and_types(self):
        described = duckdb.sql(f"describe select * from {self.raw_files()}").fetchall()
        types = {row[0]: row[1] for row in described}
        # dlt adds two columns of its own. Nothing else may be there, and no OBJECTID.
        self.assertEqual(set(types), set(SAVED) | {"_dlt_load_id", "_dlt_id"})
        self.assertEqual({column: types[column] for column in SAVED}, SAVED)

    def test_saves_only_the_columns_we_need_with_their_types(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 15, 18, 30), closed=utc(2026, 12, 16, 7, 45, 30),
                     PublicStatus="CLOSED"),
        ]

        self.load()

        self.assert_saved_columns_and_types()
        self.assertEqual(
            self.saved(
                "reference_number, public_status, category_name, council_district_number,"
                " neighborhood"
            ),
            [("261215-1", "CLOSED", "Streets Street Maintenance", "District 6", "Sierra Oaks")],
        )

    def test_prints_how_many_rows_it_loaded(self):
        self.city.rows = [city_row(number, utc(2026, 12, 15, 18, 30)) for number in (1, 2)]

        self.load()

        folder = self.folder / "raw" / "sacramento" / "requests"
        self.assertEqual(self.printed, f"2 rows loaded into {folder}\n")

    def test_times_keep_the_instant_the_city_sent(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 15, 18, 30), updated=utc(2026, 12, 17, 2, 0, 1),
                     closed=utc(2026, 12, 16, 7, 45, 30)),
        ]

        self.load()

        self.assertEqual(
            self.saved("epoch(date_created), epoch(date_updated), epoch(date_closed)"),
            [(utc(2026, 12, 15, 18, 30).timestamp(), utc(2026, 12, 17, 2, 0, 1).timestamp(),
              utc(2026, 12, 16, 7, 45, 30).timestamp())],
        )

    def test_points_are_rounded_to_about_100_metres_and_a_missing_one_stays_empty(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 15, 18, 30), point=(-121.45170689457592, 38.611782087343933)),
            city_row(2, utc(2026, 12, 15, 18, 30), point=None),
        ]

        self.load()

        self.assertEqual(
            self.saved("reference_number, latitude, longitude"),
            [("261215-1", 38.612, -121.452), ("261215-2", None, None)],
        )

    def test_a_column_with_no_value_anywhere_is_still_saved(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 15, 18, 30), point=None, CategoryName=None,
                     CouncilDistrictNumber=None, Neighborhood=None),
        ]

        self.load()

        self.assert_saved_columns_and_types()
        self.assertEqual(
            self.saved("date_closed, neighborhood, latitude, longitude"),
            [(None, None, None, None)],
        )

    def assert_a_broken_second_page_saves_nothing(self, reply):
        """The first page is good and already handed to dlt. The second one is not."""
        self.city.rows = [city_row(number, utc(2026, 12, 15, 18, 30)) for number in (1, 2)]
        self.city.page_limit = 1
        self.city.broken = {2: reply}

        with self.assertRaisesRegex(Exception, NO_LIST) as raised:
            self.load()

        # What a log shows is the whole traceback, not only the last message.
        self.assertNotIn(IN_A_REPLY, "".join(traceback.format_exception(raised.exception)))
        self.assertEqual(self.saved("reference_number"), [])
        # Nothing is left waiting either: the next run starts over and saves only its own rows.
        self.city.broken = {}
        asked = self.load()
        self.assertEqual(asked[0], "DateCreated >= TIMESTAMP '2026-12-01 08:00:00'")
        self.assertEqual(self.saved("reference_number"), [("261215-1",), ("261215-2",)])

    def test_an_error_sent_with_http_200_fails_the_run_and_saves_nothing(self):
        error = {
            "code": 400,
            "message": "Cannot perform query. Invalid query parameters.",
            "details": [f"Unable to perform query for {IN_A_REPLY}."],
        }
        for reply in ({"error": error}, {"error": error, "features": []}):
            with self.subTest(reply=sorted(reply)):
                self.setUp()
                self.assert_a_broken_second_page_saves_nothing(reply)

    def test_a_reply_with_no_list_of_features_fails_the_run_and_saves_nothing(self):
        for reply in ({"count": 2}, {"features": None}, {"features": {}}):
            with self.subTest(reply=reply):
                self.setUp()
                self.assert_a_broken_second_page_saves_nothing(reply | {"note": IN_A_REPLY})

    def test_the_error_says_how_the_reply_came_and_shows_none_of_it(self):
        """GitHub Actions logs are public, and a reply can hold names."""
        self.city.broken = {1: {"error": {"code": 400, "message": IN_A_REPLY}}}

        with self.assertRaises(RuntimeError) as raised:
            sac.fetch("1=1")

        self.assertEqual(str(raised.exception), NO_LIST)

    def test_a_passing_error_is_asked_again_after_a_wait(self):
        for code in (429, 500, 503, 599):
            with self.subTest(code=code):
                self.setUp()
                self.city.rows = [city_row(number, utc(2026, 12, 15, 18, 30)) for number in (1, 2)]
                self.city.page_limit = 1
                error = {"error": {"code": code, "message": "Try again."}}
                self.city.broken = {2: error, 3: error}  # the second page comes on the third try

                asked = self.load()

                second_page = "(DateCreated >= TIMESTAMP '2026-12-01 08:00:00') AND OBJECTID > 1"
                self.assertEqual(asked[1:4], [second_page] * 3)
                self.assertEqual(self.waits, [5, 10])
                self.assertEqual(self.saved("reference_number"), [("261215-1",), ("261215-2",)])

    def test_an_error_that_does_not_pass_fails_the_run_after_a_few_tries(self):
        self.city.rows = [city_row(1, utc(2026, 12, 15, 18, 30))]
        error = {"error": {"code": 503, "message": "Service unavailable."}}
        self.city.broken = dict.fromkeys(range(1, 20), error)

        with self.assertRaisesRegex(Exception, NO_LIST):
            self.load()

        self.assertEqual(len(self.city.asked), 5)
        self.assertEqual(self.waits, [5, 10, 20, 40])
        self.assertEqual(self.saved("reference_number"), [])

    def test_any_other_broken_reply_fails_at_once(self):
        for reply in (
            {"error": {"code": 400, "message": "Cannot perform query."}},
            {"error": {"code": 499, "message": "Token required."}},
            {"error": {"code": 600}},
            {"error": {"message": "No code at all."}},
            {"error": "no details"},
            {"count": 1},
        ):
            with self.subTest(reply=reply):
                self.setUp()
                self.city.rows = [city_row(1, utc(2026, 12, 15, 18, 30))]
                self.city.broken = {1: reply}

                with self.assertRaisesRegex(Exception, "no list of features"):
                    self.load()

                self.assertEqual((len(self.city.asked), self.waits), (1, []))

    def test_asks_for_the_columns_we_need_from_the_first_instant_of_the_day_in_california(self):
        self.city.rows = [city_row(1, utc(2026, 12, 15, 18, 30))]

        self.load()

        self.assertEqual(
            self.city.asked[0],
            (
                f"{LAYER}/query",
                {
                    "f": "json",
                    "where": "DateCreated >= TIMESTAMP '2026-12-01 08:00:00'",
                    "outFields": ASKED,
                    "orderByFields": "OBJECTID",
                    "resultRecordCount": 16_000,
                    "resultType": "standard",
                    "returnGeometry": "true",
                    "outSR": 4326,
                },
            ),
        )

    def test_a_request_made_before_the_first_day_began_in_california_is_left_out(self):
        for since, first_instant, literal in (
            ("2026-12-01", utc(2026, 12, 1, 8), "'2026-12-01 08:00:00'"),  # winter, UTC-8
            ("2025-07-01", utc(2025, 7, 1, 7), "'2025-07-01 07:00:00'"),  # summer, UTC-7
        ):
            with self.subTest(since=since):
                self.setUp()
                self.city.rows = [
                    city_row(1, first_instant.replace(hour=first_instant.hour - 1, minute=59, second=59)),
                    city_row(2, first_instant),
                ]

                asked = self.load(since=since)

                self.assertEqual(asked[0], f"DateCreated >= TIMESTAMP {literal}")
                self.assertEqual(self.saved("reference_number"), [("261215-2",)])

    def test_a_later_load_asks_for_rows_changed_or_closed_since_a_day_before_the_newest_change(self):
        self.city.rows = [
            # Closed after the newest change below. That must not move the bookmark.
            city_row(1, utc(2026, 12, 15, 18, 30), closed=utc(2026, 12, 23)),
            city_row(2, utc(2026, 12, 16, 8), updated=utc(2026, 12, 20, 18, 30)),
        ]
        self.load()
        # Made before the first day, so it isn't wanted however recently it changed.
        self.city.rows.append(
            city_row(3, utc(2026, 11, 20, 18), updated=utc(2026, 12, 21, 6), closed=utc(2026, 12, 21, 6))
        )
        self.city.rows.append(city_row(4, utc(2026, 12, 21, 7)))

        second = self.load()
        third = self.load()

        self.assertEqual(
            second[0],
            "(DateUpdated >= TIMESTAMP '2026-12-19 18:30:00'"
            " OR DateClosed >= TIMESTAMP '2026-12-19 18:30:00')"
            " AND DateCreated >= TIMESTAMP '2026-12-01 08:00:00'",
        )
        self.assertEqual(
            third[0],
            "(DateUpdated >= TIMESTAMP '2026-12-20 07:00:00'"
            " OR DateClosed >= TIMESTAMP '2026-12-20 07:00:00')"
            " AND DateCreated >= TIMESTAMP '2026-12-01 08:00:00'",
        )
        self.assertEqual(
            sorted(set(self.saved("reference_number"))),
            [("261215-1",), ("261215-2",), ("261215-4",)],
        )

    def test_a_row_closed_without_a_new_update_time_is_saved_by_the_next_load(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 10, 18)),
            city_row(2, utc(2026, 12, 20, 18, 30)),
        ]
        self.load()
        # Closed on the 22nd. DateUpdated still says the 10th, nine days before the
        # oldest change the next load asks for.
        self.city.rows[0] = city_row(
            1, utc(2026, 12, 10, 18), closed=utc(2026, 12, 22, 9), PublicStatus="CLOSED"
        )

        self.load()

        self.assertIn(
            ("261215-1", "CLOSED", utc(2026, 12, 22, 9).timestamp()),
            self.saved("reference_number, public_status, epoch(date_closed)"),
        )

    def test_the_bookmark_never_moves_back(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 10, 18)),
            city_row(2, utc(2026, 12, 20, 18, 30)),
        ]
        self.load()
        # The city takes row 2 away. All that is left to send is a row that was closed
        # without its update time moving, ten days older than the bookmark.
        self.city.rows = [city_row(1, utc(2026, 12, 10, 18), closed=utc(2026, 12, 22, 9))]

        second = self.load()
        third = self.load()

        self.assertIn("DateUpdated >= TIMESTAMP '2026-12-19 18:30:00'", second[0])
        self.assertEqual(third[0], second[0])

    def test_a_row_with_no_update_time_is_saved_and_leaves_the_bookmark_to_the_others(self):
        self.city.rows = [
            city_row(1, utc(2026, 12, 15, 18, 30), DateUpdated=None),
            city_row(2, utc(2026, 12, 16, 8)),
        ]
        self.load()

        asked = self.load()

        self.assertEqual(
            sorted(set(self.saved("reference_number"))), [("261215-1",), ("261215-2",)]
        )
        self.assertIn("DateUpdated >= TIMESTAMP '2026-12-15 08:00:00'", asked[0])

    def test_a_later_load_with_nothing_new_finishes_and_adds_nothing(self):
        self.city.rows = [city_row(1, utc(2026, 12, 20, 18, 30))]
        self.load()
        self.city.rows = []

        second = self.load()
        third = self.load()

        self.assertEqual(self.saved("reference_number"), [("261215-1",)])
        self.assertIn("DateUpdated >= TIMESTAMP '2026-12-19 18:30:00'", third[0])
        self.assertEqual(third[0], second[0])

    def test_a_later_load_that_fails_saves_nothing_and_asks_from_the_same_point_again(self):
        self.city.rows = [city_row(1, utc(2026, 12, 20, 18, 30))]
        self.load()
        self.city.rows += [city_row(2, utc(2026, 12, 21, 7)), city_row(3, utc(2026, 12, 22, 7))]
        self.city.page_limit = 1
        # A 400 is not asked again, so one broken reply is enough to fail the run.
        self.city.broken = {2: {"error": {"code": 400, "message": "Cannot perform query."}}}

        with self.assertRaisesRegex(Exception, NO_LIST):
            self.load()

        self.assertEqual(self.saved("reference_number"), [("261215-1",)])
        self.city.broken = {}
        asked = self.load()
        self.assertIn("DateUpdated >= TIMESTAMP '2026-12-19 18:30:00'", asked[0])
        self.assertEqual(
            sorted(set(self.saved("reference_number"))),
            [("261215-1",), ("261215-2",), ("261215-3",)],
        )

    def test_with_the_state_folder_gone_it_asks_from_the_bookmark_kept_with_the_raw_files(self):
        # The nightly run starts on an empty machine, with only the raw files brought back.
        self.city.rows = [city_row(1, utc(2026, 12, 20, 18, 30))]
        self.load()
        shutil.rmtree(self.folder / "state")
        self.city.rows.append(city_row(2, utc(2026, 12, 21, 7)))

        asked = self.load()

        self.assertEqual(
            asked[0],
            "(DateUpdated >= TIMESTAMP '2026-12-19 18:30:00'"
            " OR DateClosed >= TIMESTAMP '2026-12-19 18:30:00')"
            " AND DateCreated >= TIMESTAMP '2026-12-01 08:00:00'",
        )
        self.assertEqual(
            sorted(set(self.saved("reference_number"))), [("261215-1",), ("261215-2",)]
        )

    def assert_the_next_run_saves_what_was_left_and_still_does_its_own(self, fail_a_run):
        """`fail_a_run` runs the loader so that it stops after the rows were downloaded."""
        self.city.rows = [city_row(1, utc(2026, 12, 20, 18, 30))]
        self.load()
        self.city.rows.append(city_row(2, utc(2026, 12, 21, 7)))
        fail_a_run()
        self.city.rows.append(city_row(3, utc(2026, 12, 22, 7)))

        asked = self.load()

        self.assertTrue(asked, "the city was never asked")
        self.assertEqual(
            sorted(set(self.saved("reference_number"))),
            [("261215-1",), ("261215-2",), ("261215-3",)],
        )
        # dbt reads only Parquet, so nothing may be left in another format.
        files = self.folder.glob("raw/sacramento/requests/*")
        self.assertEqual({file.suffix for file in files}, {".parquet"})
        # Rows 1 and 2 were left waiting. Its own request then brings all three.
        folder = self.folder / "raw" / "sacramento" / "requests"
        self.assertEqual(
            self.printed, f"3 rows loaded into {folder}, plus 2 an earlier run had left waiting\n"
        )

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

    def test_with_no_since_it_asks_from_two_years_before_today_in_california(self):
        with mock.patch.object(sac, "datetime", Clock):
            asked = self.load(since=None)

        self.assertEqual(asked[0], "DateCreated >= TIMESTAMP '2024-12-28 08:00:00'")

    def test_reads_page_after_page_by_object_id_until_one_comes_back_empty(self):
        self.city.rows = [city_row(number, utc(2026, 12, 15, 18, 30)) for number in (1, 2, 3, 4, 5)]
        self.city.page_limit = 2

        asked = self.load()

        first = "DateCreated >= TIMESTAMP '2026-12-01 08:00:00'"
        self.assertEqual(
            asked,
            # The third page is short, and that alone must not end the load.
            [first, f"({first}) AND OBJECTID > 2", f"({first}) AND OBJECTID > 4",
             f"({first}) AND OBJECTID > 5"],
        )
        self.assertEqual(
            self.saved("reference_number"),
            [(f"261215-{number}",) for number in (1, 2, 3, 4, 5)],
        )


class Options(unittest.TestCase):
    """Only reads the options: running the loader like this would write the real data."""

    def test_with_no_options_it_loads_two_years_into_the_real_folders(self):
        with mock.patch.object(sys, "argv", ["sacramento.py"]):
            args = sac.options(today=date(2026, 12, 28))

        self.assertEqual(
            vars(args),
            {"since": date(2024, 12, 28), "pipeline": "sacramento",
             "raw_dir": Path("data/raw"), "state_dir": Path("data/state")},
        )

    def test_two_years_before_a_leap_day(self):
        self.assertEqual(sac.two_years_before(date(2028, 2, 29)), date(2026, 2, 28))


if __name__ == "__main__":
    unittest.main()
