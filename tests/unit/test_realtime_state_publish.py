"""classify_events, publish and store_events of spark/streaming/realtime_aggregates.py on local Spark.

The Iceberg tables they read are local DataFrames behind a small session
wrapper and ClickHouse is a recording client, so the conflict rules, the
current-state counts and the published windows are checked without services.
"""
import importlib.util
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

from spark.streaming import realtime_aggregates as job

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
NOW = datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc)
EVENTS = ("event_id string, event_time timestamp, event_type string, patient_id string, encounter_id string, "
          "department string, is_abnormal boolean")
ENCOUNTERS = ("encounter_id string, patient_id string, department string, event_time timestamp, event_id string, "
              "event_type string, event_priority int, seen_admission boolean")


def at(minutes):
    return NOW + timedelta(minutes=minutes)


class Session:
    def __init__(self, spark, tables):
        self.spark = spark
        self.tables = tables
        self.catalog = SimpleNamespace(tableExists=lambda name: name in tables)

    def table(self, name):
        return self.tables[name]


class Client:
    def __init__(self):
        self.inserts = {}

    def insert(self, table, rows):
        self.inserts[table] = list(rows)


class StoreEventsTests(unittest.TestCase):
    def test_a_mongodb_outage_is_logged_and_the_batch_goes_on(self):
        with mock.patch("spark.common.mongo.write_frame", side_effect=ConnectionError("mongo down")), \
                mock.patch.dict(os.environ, {"MONGO_WRITE_REQUIRED": "false"}), \
                self.assertLogs(job.LOG, "ERROR") as logs:
            job.store_events(object(), {}, 12)
        self.assertIn("batch_id=12 mongo_write=failed", logs.output[0])

    def test_a_required_mongodb_write_stops_the_batch(self):
        with mock.patch("spark.common.mongo.write_frame", side_effect=ConnectionError("mongo down")), \
                mock.patch.dict(os.environ, {"MONGO_WRITE_REQUIRED": "true"}):
            with self.assertRaises(ConnectionError):
                job.store_events(object(), {}, 12)


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class SparkStateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("realtime-state-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def session(self, encounters=(), events=(), quarantine_rows=None):
        tables = {"iceberg.silver.realtime_encounters": self.spark.createDataFrame(list(encounters), ENCOUNTERS),
                  "iceberg.silver.realtime_events": self.spark.createDataFrame(list(events), EVENTS)}
        if quarantine_rows is not None:
            tables["iceberg.bronze.stream_events_quarantine"] = self.spark.range(quarantine_rows)
        return Session(self.spark, tables)

    def classify(self, events, encounters=()):
        frame = self.spark.createDataFrame(events, EVENTS)
        return {row["event_id"]: row["error_reason"]
                for row in job.classify_events(self.session(encounters), frame).collect()}

    def test_events_of_one_patient_in_order_are_accepted(self):
        reasons = self.classify([("a1", at(0), "ADMISSION", "P1", "E1", "ICU", None),
                                 ("l1", at(5), "LAB_RESULT", "P1", "E1", "ICU", True),
                                 ("d1", at(9), "DISCHARGE", "P1", "E1", "ICU", None)])
        self.assertEqual(reasons, {"a1": None, "l1": None, "d1": None})

    def test_an_encounter_claimed_by_another_patient_is_rejected(self):
        reasons = self.classify([("a1", at(0), "ADMISSION", "P1", "E1", "ICU", None),
                                 ("x1", at(1), "TRANSFER", "P2", "E1", "SURGERY", None)])
        self.assertEqual(reasons["x1"], "ENCOUNTER_PATIENT_CONFLICT")
        existing = [("E9", "P7", "ICU", at(-60), "old", "ADMISSION", 1, True)]
        self.assertEqual(self.classify([("y1", at(0), "LAB_RESULT", "P8", "E9", "ICU", False)], existing),
                         {"y1": "ENCOUNTER_PATIENT_CONFLICT"})

    def test_admission_or_transfer_after_a_discharge_is_rejected(self):
        reasons = self.classify([("d1", at(0), "DISCHARGE", "P1", "E1", "ICU", None),
                                 ("t1", at(3), "TRANSFER", "P1", "E1", "SURGERY", None),
                                 ("l1", at(4), "LAB_RESULT", "P1", "E1", "ICU", False)])
        self.assertEqual(reasons, {"d1": None, "t1": "EVENT_AFTER_DISCHARGE", "l1": None})
        closed = [("E2", "P2", "ICU", at(-30), "dx", "DISCHARGE", 3, True)]
        self.assertEqual(self.classify([("a2", at(0), "ADMISSION", "P2", "E2", "ICU", None)], closed),
                         {"a2": "EVENT_AFTER_DISCHARGE"})

    def test_publish_counts_current_patients_and_icu_beds(self):
        encounters = [("E1", "P1", "ICU", at(-50), "a", "ADMISSION", 1, True),
                      ("E2", "P2", "SURGERY", at(-40), "b", "TRANSFER", 2, True),
                      ("E3", "P3", "ICU", at(-30), "c", "DISCHARGE", 3, True),         # gone home
                      ("E4", "P4", "ICU", at(-20), "d", "TRANSFER", 2, False)]         # admission not seen
        events = [("a1", at(-3), "ADMISSION", "P1", "E1", "ICU", None),
                  ("a2", at(-3), "ADMISSION", "P5", "E5", "ICU", None),
                  ("d1", at(-2), "DISCHARGE", "P3", "E3", "ICU", None),
                  ("l1", at(-1), "LAB_RESULT", "P1", "E1", "ICU", True),
                  ("l2", at(-1), "LAB_RESULT", "P1", "E1", "ICU", False),
                  ("old", at(-20), "ADMISSION", "P9", "E9", "ICU", None)]             # outside 15 minutes
        client = Client()
        with mock.patch.dict(os.environ, {"REALTIME_ICU_BEDS": "12"}):
            state = job.publish(self.session(encounters, events, quarantine_rows=4), client, processed=6,
                                duration=1.5, as_of=NOW)
        self.assertEqual((state["current_patients"], state["icu_occupancy"], state["total_icu_beds"]), (2, 1, 12))
        self.assertEqual((state["invalid_events"], state["processed_events"]), (4, 6))
        departments = client.inserts["department_snapshots"]
        self.assertEqual(sum(row["admissions_5m"] for row in departments), 2)
        self.assertEqual(sum(row["discharges_5m"] for row in departments), 1)
        self.assertEqual(sum(row["abnormal_labs"] for row in client.inserts["lab_snapshots"]), 1)
        version = client.inserts["published_snapshots"][0]["snapshot_version"]
        self.assertEqual({row["snapshot_version"] for row in departments}, {version})
        self.assertEqual(list(client.inserts), ["department_snapshots", "lab_snapshots", "hospital_snapshots",
                                                "published_snapshots"])            # the version is exposed last

    def test_publish_refuses_a_non_positive_icu_capacity(self):
        with mock.patch.dict(os.environ, {"REALTIME_ICU_BEDS": "0"}), self.assertRaises(ValueError):
            job.publish(self.session(), Client(), as_of=NOW)

    def test_publish_reports_arrival_latency_when_given(self):
        published = 1_000_000.0
        with mock.patch.object(job.time, "time", return_value=published):
            state = job.publish(self.session(), Client(), as_of=NOW,
                                arrival_percentiles=[(published - 9) * 1000, (published - 2) * 1000])
        self.assertEqual((state["latency_p50_seconds"], state["latency_p95_seconds"]), (2.0, 9.0))
        self.assertEqual(state["invalid_events"], 0)                                 # no quarantine table yet


if __name__ == "__main__":
    unittest.main()
