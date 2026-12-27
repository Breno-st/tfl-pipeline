"""Tests for the collection layer. No test touches the network: a fake opener serves payloads."""

from __future__ import annotations

import json
import logging
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from collection.client import TflClient  # noqa: E402
from collection.collector import Collector, ReprocessFlow  # noqa: E402
from collection.datasets import build_datasets  # noqa: E402
from collection.endpoints import Endpoints  # noqa: E402
from collection.errors import AccessError, CorruptPayloadError  # noqa: E402
from collection.orchestration import QualityGate, Schedule, TflPipeline  # noqa: E402
from collection.settings import Settings  # noqa: E402
from collection.store import Workspace  # noqa: E402

SECRET = "SECRET-KEY-FOR-TESTS"

STOP_PAGE = {"total": 1, "page": 1, "stopPoints": [{
    "naptanId": "940gzzluoxc", "stopType": "NaptanMetroStation",
    "commonName": "  Oxford Circus ", "lat": 51.515, "lon": -0.1415, "unused": "ignored",
}]}
LINES = [{"id": "victoria", "name": "Victoria", "modeName": "tube", "created": "2020-01-01",
          "modified": "2021-01-01", "serviceTypes": [{"name": "Regular"}]}]
SEQUENCE = {"lineId": "victoria", "direction": "inbound", "isOutboundOnly": False, "mode": "tube",
            "orderedLineRoutes": [{"name": "Walthamstow - Brixton",
                                   "naptanIds": ["940GZZLUBXN", "940GZZLUOXC"],
                                   "serviceType": "Regular"}]}
TIMETABLE = {"timetable": {"departureStopId": "940GZZLUBXN", "routes": [{
    "stationIntervals": [{"id": "1", "intervals": [{"stopId": "940GZZLUOXC", "timeToArrival": 120.0}]}],
    "schedules": [{"name": "Monday",
                   "knownJourneys": [{"intervalId": 0}, {"intervalId": 0}, {"intervalId": 2}],
                   "periods": [{"fromTime": {"hour": 5, "minute": 30}, "toTime": {"hour": 6, "minute": 0}},
                               {"fromTime": {"hour": 6, "minute": 0}, "toTime": {"hour": 23, "minute": 59}}]}],
}]}}


class FakeTfl:
    """Serves JSON by path. A route value may be a callable(query) -> (status, body)."""

    def __init__(self, routes: dict):
        self.routes = routes
        self.calls: list[str] = []

    def __call__(self, url: str, timeout: float):
        self.calls.append(url)
        parts = urlsplit(url)
        handler = self.routes.get(parts.path)
        if handler is None:
            return 404, b"{}"
        if callable(handler):
            return handler(parse_qs(parts.query))
        return 200, json.dumps(handler).encode("utf-8")


def ok(payload):
    return lambda query: (200, json.dumps(payload).encode("utf-8"))


class CollectionTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.settings = Settings(app_key=SECRET, bronze_dir=self.root / "bronze", silver_dir=self.root / "silver",
                                 stop_types=("NaptanMetroStation",), modes=("tube",),
                                 min_interval=0.0, max_attempts=2)
        self.sleep = mock.patch("collection.decorators.time.sleep").start()
        self.addCleanup(mock.patch.stopall)
        self.addCleanup(self._tmp.cleanup)

    def _pipeline(self, routes):
        opener = FakeTfl(routes)
        client = TflClient(self.settings, opener=opener)
        datasets = build_datasets(self.settings, Endpoints(client))
        workspace = Workspace(self.settings.bronze_dir, self.settings.silver_dir)
        return opener, datasets, workspace

    def test_stop_points_are_validated_and_cleaned(self):
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": ok(STOP_PAGE)})
        stops = datasets[0]
        Collector(ws, 2).collect(stops, stops.keys(ws))
        rows = ws.rows("stop_points")["stop_points"]
        self.assertEqual(rows, [{"naptanId": "940GZZLUOXC", "stopType": "NaptanMetroStation",
                                 "commonName": "Oxford Circus", "lat": 51.515, "lon": -0.1415}])
        self.assertEqual(ws.entry("stop_points", "tube")["status"], "ok")

    def test_only_station_types_are_kept_and_duplicates_collapse_on_export(self):
        mixed = json.loads(json.dumps(STOP_PAGE))
        platform = json.loads(json.dumps(STOP_PAGE["stopPoints"][0]))
        platform.update(naptanId="940GZZLUOXC1", stopType="NaptanMetroPlatform")
        mixed["stopPoints"].append(platform)
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": ok(mixed),
                                          "/StopPoint/Mode/overground": ok(STOP_PAGE)})
        stops = datasets[0]
        self.settings  # same settings; second mode repeats the station
        Collector(ws, 2).collect(stops, ["tube"])
        Collector(ws, 2).collect(stops, ["overground"])
        self.assertEqual([r["naptanId"] for r in ws.rows("stop_points")["stop_points"]],
                         ["940GZZLUOXC", "940GZZLUOXC"])  # platform dropped, station seen twice
        from collection.datasets import export_map
        ws.export(export_map(datasets))
        lines = (self.settings.silver_dir / "csv" / "stop_points.csv").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 2)  # header + one station

    def test_out_of_bounds_coordinates_are_corrupt_and_quarantined(self):
        bad = json.loads(json.dumps(STOP_PAGE))
        bad["stopPoints"][0]["lat"] = 10.0  # not London
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": ok(bad)})
        stops = datasets[0]
        outcome = Collector(ws, 2).collect(stops, stops.keys(ws))
        self.assertEqual(outcome, {"corrupt": 1})
        self.assertEqual(ws.entry("stop_points", "tube")["status"], "corrupt")
        self.assertEqual(ws.rows("stop_points"), {})  # nothing reaches silver
        quarantined = list((self.settings.bronze_dir / "_quarantine" / "stop_points").glob("*.json"))
        self.assertEqual(len(quarantined), 1)
        self.assertIn("latitude 10.0", json.loads(quarantined[0].read_text())["reason"])

    def test_transient_errors_are_retried_then_succeed(self):
        responses = iter([(503, b""), (429, b""), (200, json.dumps(STOP_PAGE).encode())])
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": lambda q: next(responses)})
        stops = datasets[0]
        outcome = Collector(ws, 2).collect(stops, ["tube"])
        self.assertEqual(outcome, {"ok": 1})
        self.assertEqual(self.sleep.call_count, 2)

    def test_empty_result_is_missing_not_ok(self):
        empty = {"total": 0, "page": 1, "stopPoints": []}
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": ok(empty)})
        stops = datasets[0]
        self.assertEqual(Collector(ws, 2).collect(stops, ["tube"]), {"missing": 1})

    def test_access_error_stops_the_run(self):
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": lambda q: (403, b"")})
        with self.assertRaises(AccessError):
            Collector(ws, 2).collect(datasets[0], ["tube"])

    def test_error_messages_do_not_contain_the_key(self):
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": lambda q: (500, b"")})
        with self.assertLogs("collection", level=logging.DEBUG) as logs:
            Collector(ws, 1).collect(datasets[0], ["tube"])
        text = "\n".join(logs.output) + json.dumps(list(ws.entries()))
        self.assertNotIn(SECRET, text)
        self.assertIn("StopPoint", text)

    def test_reprocess_recovers_a_corrupt_key_on_the_next_pass(self):
        broken = json.loads(json.dumps(LINES))
        broken[0]["modeName"] = ""  # fails validation
        state = {"fixed": False}

        def lines(query):
            return (200, json.dumps(LINES if state["fixed"] else broken).encode())

        routes = {"/StopPoint/Mode/tube": ok(STOP_PAGE), "/Line/Mode/tube": lines,
                  "/Line/victoria/Route/Sequence/all": ok(SEQUENCE),
                  "/Line/victoria/Timetable/940GZZLUBXN/to/940GZZLUOXC": ok(TIMETABLE)}
        _, datasets, ws = self._pipeline(routes)
        first = ReprocessFlow(ws, datasets, 2).run()
        self.assertEqual(ws.entry("lines", "tube")["status"], "corrupt")
        self.assertEqual(first["datasets"]["route_sequences"]["attempted"], 0)  # no line ids yet

        state["fixed"] = True
        second = ReprocessFlow(ws, datasets, 2).run()
        self.assertEqual(ws.entry("lines", "tube")["status"], "ok")
        self.assertEqual(ws.entry("lines", "tube")["attempts"], 2)
        self.assertEqual(second["needs_review"], [])
        self.assertTrue((self.settings.silver_dir / "csv" / "timetable_times.csv").exists())

    def test_tampered_raw_file_is_detected_and_refetched(self):
        routes = {"/StopPoint/Mode/tube": ok(STOP_PAGE)}
        opener, datasets, ws = self._pipeline(routes)
        ReprocessFlow(ws, datasets, 2).run()
        self.assertEqual(ws.entry("stop_points", "tube")["status"], "ok")

        raw = self.settings.bronze_dir / "stop_points" / "tube.json"
        raw.write_text(raw.read_text().replace("Oxford", "Tampered"), encoding="utf-8")
        ReprocessFlow(ws, datasets, 2).run()
        self.assertEqual(ws.entry("stop_points", "tube")["status"], "ok")
        self.assertIn("Oxford", raw.read_text(encoding="utf-8"))

    def test_keys_past_the_attempt_limit_need_review(self):
        _, datasets, ws = self._pipeline({"/StopPoint/Mode/tube": lambda q: (404, b"")})
        ReprocessFlow(ws, datasets, 2).run()
        review = ReprocessFlow(ws, datasets, 2).run()["needs_review"]
        self.assertEqual([(r["dataset"], r["status"], r["attempts"]) for r in review],
                         [("stop_points", "missing", 2), ("lines", "missing", 2)])

    def test_timetable_keys_and_rows(self):
        _, datasets, ws = self._pipeline({})
        ws.record("route_sequences", "victoria", status="ok", attempts=1)
        ws.save_rows("route_sequences", "victoria", {"route_sequences": [{
            "lineId": "victoria", "naptanIds": ["940GZZLUBXN", "940GZZLUOXC", "940GZZLUHBN"]}]})
        timetables = datasets[3]
        self.assertEqual(timetables.keys(ws), [
            "victoria|940GZZLUBXN|940GZZLUOXC", "victoria|940GZZLUOXC|940GZZLUHBN"])

        tables = timetables.rows("victoria|940GZZLUBXN|940GZZLUOXC", TIMETABLE)
        self.assertEqual(tables["timetable_times"][0]["timeToArrival"], 120.0)
        schedule = tables["timetable_schedules"][0]
        self.assertEqual((schedule["start"], schedule["end"]), ("05:30", "23:59"))
        self.assertAlmostEqual(schedule["Interval_0"], 2 / 3)
        self.assertEqual(schedule["Interval_1"], 0.0)  # an empty bucket is 0, not missing

    def test_service_day_hours_past_midnight_are_accepted(self):
        doc = json.loads(json.dumps(TIMETABLE))
        doc["timetable"]["routes"][0]["schedules"][0]["periods"][1]["toTime"] = {"hour": 25, "minute": 10}
        _, datasets, _ = self._pipeline({})
        schedule = datasets[3].rows("victoria|940GZZLUBXN|940GZZLUOXC", doc)["timetable_schedules"][0]
        self.assertEqual(schedule["end"], "25:10")  # kept as TfL reports it

    def test_hours_beyond_the_service_day_are_corrupt(self):
        doc = json.loads(json.dumps(TIMETABLE))
        doc["timetable"]["routes"][0]["schedules"][0]["periods"][1]["toTime"] = {"hour": 31, "minute": 0}
        _, datasets, _ = self._pipeline({})
        with self.assertRaises(CorruptPayloadError):
            datasets[3].rows("victoria|940GZZLUBXN|940GZZLUOXC", doc)

    def test_schedule_without_journeys_has_empty_shares_not_zero(self):
        doc = json.loads(json.dumps(TIMETABLE))
        doc["timetable"]["routes"][0]["schedules"][0]["knownJourneys"] = []
        _, datasets, _ = self._pipeline({})
        schedule = datasets[3].rows("victoria|940GZZLUBXN|940GZZLUOXC", doc)["timetable_schedules"][0]
        self.assertIsNone(schedule["Interval_0"])

    def test_bad_timetable_interval_id_is_corrupt(self):
        doc = json.loads(json.dumps(TIMETABLE))
        doc["timetable"]["routes"][0]["schedules"][0]["knownJourneys"] = [{"intervalId": 99}]
        _, datasets, _ = self._pipeline({})
        with self.assertRaises(CorruptPayloadError):
            datasets[3].rows("victoria|940GZZLUBXN|940GZZLUOXC", doc)

    def test_export_writes_csv_with_list_columns_joined(self):
        _, datasets, ws = self._pipeline({})
        ws.record("route_sequences", "victoria", status="ok", attempts=1)
        ws.save_rows("route_sequences", "victoria", {"route_sequences": [{
            "lineId": "victoria", "direction": "inbound", "isOutboundOnly": False, "mode": "tube",
            "routeName": "A", "serviceType": "Regular", "naptanIds": ["940GZZLUBXN", "940GZZLUOXC"]}]})
        from collection.datasets import export_map
        ws.export(export_map(datasets))
        text = (self.settings.silver_dir / "csv" / "route_sequences.csv").read_text(encoding="utf-8")
        self.assertIn("940GZZLUBXN|940GZZLUOXC", text)

    # --- bronze, parquet and orchestration -------------------------------------------

    def _full_routes(self, timetable=None):
        routes = {"/StopPoint/Mode/tube": ok(STOP_PAGE), "/Line/Mode/tube": ok(LINES),
                  "/Line/victoria/Route/Sequence/all": ok(SEQUENCE)}
        routes["/Line/victoria/Timetable/940GZZLUBXN/to/940GZZLUOXC"] = (
            ok(TIMETABLE) if timetable is None else timetable)
        return routes

    def _pipeline_run(self, routes, schedule=None, gate=None):
        opener, datasets, ws = self._pipeline(routes)
        pipeline = TflPipeline(ws, datasets, 2, schedule or Schedule(), gate)
        return opener, ws, pipeline

    def test_stages_run_in_order(self):
        _, _, pipeline = self._pipeline_run({})
        self.assertEqual([name for name, _ in pipeline.stages()],
                         ["collect", "reprocess", "quality_gate", "publish"])

    def test_bronze_files_are_checksummed_and_validated_payloads_only(self):
        _, ws, pipeline = self._pipeline_run(self._full_routes())
        pipeline.run()
        raw = self.settings.bronze_dir / "lines" / "tube.json"
        self.assertTrue(raw.exists())
        self.assertEqual(ws.verify(), [])
        self.assertEqual(len(ws.entry("lines", "tube")["sha256"]), 64)

    def test_full_run_publishes_typed_parquet(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        _, ws, pipeline = self._pipeline_run(self._full_routes())
        report = pipeline.run()
        self.assertEqual(report["status"], "ok")
        self.assertEqual(report["needs_review"], [])

        stops = pq.read_table(self.settings.silver_dir / "stop_points.parquet")
        self.assertEqual(stops.schema.field("lat").type, pa.float64())
        self.assertEqual(stops.num_rows, 1)
        routes = pq.read_table(self.settings.silver_dir / "route_sequences.parquet")
        self.assertEqual(routes.schema.field("naptanIds").type, pa.list_(pa.string()))
        self.assertEqual(routes.schema.field("isOutboundOnly").type, pa.bool_())
        self.assertEqual(routes.column("naptanIds")[0].as_py(), ["940GZZLUBXN", "940GZZLUOXC"])
        schedules = pq.read_table(self.settings.silver_dir / "timetable_schedules.parquet")
        self.assertEqual(schedules.schema.field("Interval_0").type, pa.float64())

    def test_parquet_schema_is_stable_when_a_table_is_empty(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        _, datasets, ws = self._pipeline({})
        from collection.datasets import export_map
        ws.export(export_map(datasets))  # nothing collected yet
        empty = pq.read_table(self.settings.silver_dir / "timetable_schedules.parquet")
        self.assertEqual(empty.num_rows, 0)
        self.assertEqual(empty.schema.field("Interval_3").type, pa.float64())

    def test_failed_gate_stops_before_publish(self):
        routes = self._full_routes(timetable=lambda q: (404, b"{}"))
        _, ws, pipeline = self._pipeline_run(routes)
        report = pipeline.run()
        self.assertEqual(report["status"], "gate_failed")
        self.assertNotIn("publish", report["stages"])
        self.assertFalse((self.settings.silver_dir / "stop_points.parquet").exists())
        failed = [d["dataset"] for d in report["stages"]["quality_gate"]["datasets"] if not d["passed"]]
        self.assertEqual(failed, ["timetables"])

    def test_gate_tolerates_the_configured_share_of_missing_timetables(self):
        routes = self._full_routes(timetable=lambda q: (404, b"{}"))
        gate = QualityGate(max_not_ok={"stop_points": 0.0, "lines": 0.0, "route_sequences": 0.0,
                                       "timetables": 1.0})
        _, ws, pipeline = self._pipeline_run(routes, gate=gate)
        self.assertEqual(pipeline.run()["status"], "ok")

    def test_disabled_schedule_skips_scheduled_runs_without_touching_the_api(self):
        opener, _, pipeline = self._pipeline_run(self._full_routes(), schedule=Schedule(enabled=False))
        report = pipeline.run(scheduled=True)
        self.assertEqual(report["status"], "skipped")
        self.assertEqual(opener.calls, [])

    def test_enabled_schedule_runs(self):
        _, _, pipeline = self._pipeline_run(self._full_routes(), schedule=Schedule(enabled=True))
        self.assertEqual(pipeline.run(scheduled=True)["status"], "ok")

    def test_manual_run_ignores_the_schedule_switch(self):
        _, _, pipeline = self._pipeline_run(self._full_routes(), schedule=Schedule(enabled=False))
        self.assertEqual(pipeline.run()["status"], "ok")

    def test_schedule_is_off_by_default_and_read_from_the_environment(self):
        self.assertFalse(Schedule().enabled)
        self.assertFalse(Schedule.from_env({}).enabled)
        self.assertTrue(Schedule.from_env({"TFL_SCHEDULE_ENABLED": "True"}).enabled)
        self.assertEqual(Schedule.from_env({"TFL_SCHEDULE_CRON": "0 6 * * *"}).cron, "0 6 * * *")

    def test_second_run_does_not_refetch_ok_keys(self):
        opener, _, pipeline = self._pipeline_run(self._full_routes())
        pipeline.run()
        calls = len(opener.calls)
        pipeline.run()
        self.assertEqual(len(opener.calls), calls)


if __name__ == "__main__":
    unittest.main()
