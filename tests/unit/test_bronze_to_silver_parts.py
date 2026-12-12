"""Silver keeps a batch part and a stream part (local Iceberg; downloads the Iceberg runtime once).

Needs its own JVM (the Iceberg runtime cannot be added to a running one), so it runs only when
RUN_ICEBERG_TESTS=1: ``make test-silver-parts``.
"""

import importlib.util
import json
import os
import shutil
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from test_stream_silver_input import CUTOFF, INGESTED, RAW_DDL, event, handover_visit, outpatient_visit

ROOT = Path(__file__).resolve().parents[2]
BATCH = "b1"


def ts(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc) if value else None


def statements(name):
    sql = "\n".join(line for line in (ROOT / "sql" / "iceberg" / name).read_text(encoding="utf-8").splitlines()
                    if not line.lstrip().startswith("--"))
    return [part.strip() for part in sql.split(";") if part.strip()]


@unittest.skipUnless(importlib.util.find_spec("pyspark") and os.environ.get("RUN_ICEBERG_TESTS") == "1",
                     "set RUN_ICEBERG_TESTS=1 (make test-silver-parts)")
class SilverPartsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        os.environ["TZ"] = "UTC"
        time.tzset()
        cls.warehouse = tempfile.mkdtemp(prefix="silver-parts-")
        cls.spark = (SparkSession.builder.master("local[2]").appName("silver-parts-test")
                     .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.0")
                     .config("spark.sql.extensions",
                             "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                     .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
                     .config("spark.sql.catalog.iceberg.type", "hadoop")
                     .config("spark.sql.catalog.iceberg.warehouse", cls.warehouse)
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.warehouse, ignore_errors=True)

    def setUp(self):
        for namespace in ("bronze", "silver"):
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{namespace}")
            for table in self.spark.sql(f"SHOW TABLES IN iceberg.{namespace}").collect():
                self.spark.sql(f"DROP TABLE iceberg.{namespace}.{table.tableName} PURGE")
        for statement in statements("create_bronze_tables.sql") + statements("create_stream_bronze_tables.sql"):
            self.spark.sql(statement)
        self.write_batch_bronze()

    # --- data -----------------------------------------------------------------

    def bronze(self, table, rows, schema):
        meta = ("file.parquet", INGESTED, BATCH, None, 1)
        frame = self.spark.createDataFrame([row + meta for row in rows], schema + ", _source STRING, "
                                           "_ingested_at TIMESTAMP, _batch_id STRING, _event_id STRING, "
                                           "_schema_version INT")
        frame.writeTo(f"iceberg.bronze.{table}").append()

    def write_batch_bronze(self, gender="M"):
        self.bronze("patients_raw", [("P000000001", gender, 1950, "Hanoi", "A", "1", ts("2026-01-01T00:00:00"))],
                    "patient_id STRING, gender STRING, birth_year INT, city STRING, full_name STRING, "
                    "national_id STRING, created_at TIMESTAMP")
        self.bronze("encounters_raw", [
            ("E000000001", "P000000001", "inpatient", "INTERNAL_MEDICINE", ts("2026-08-30T14:22:10"), None, "admitted"),
            ("E000000002", "P000000001", "outpatient", "SURGERY", ts("2026-07-01T08:00:00"),
             ts("2026-07-01T09:00:00"), "discharged")],
            "encounter_id STRING, patient_id STRING, encounter_type STRING, department STRING, "
            "admission_time TIMESTAMP, discharge_time TIMESTAMP, status STRING")

    def write_stream(self, events):
        self.spark.sql("DELETE FROM iceberg.bronze.stream_events_raw")
        rows = [("hospital.events", 0, offset, INGESTED, bytearray(json.dumps(body).encode()), "kafka", INGESTED,
                 1, body["event_id"], 1, datetime.fromisoformat(body["event_time"].replace("Z", "+00:00")))
                for offset, body in enumerate(events)]
        self.spark.createDataFrame(rows, RAW_DDL).writeTo("iceberg.bronze.stream_events_raw").append()

    def run_part(self, part, entities=("patients", "encounters")):
        from spark.batch.bronze_to_silver import run

        return run(self.spark, list(entities), part=part, cutoff=CUTOFF if part == "stream" else None)

    def silver(self, table, *columns):
        return sorted(tuple(row) for row in self.spark.table(f"iceberg.silver.{table}").select(*columns).collect())

    def quarantine(self):
        return sorted((row.entity, row.record_key, tuple(row.reason_codes), row._source)
                      for row in self.spark.table("iceberg.silver.quarantine").collect())

    # --- tests ----------------------------------------------------------------

    def test_stream_part_keeps_batch_rows_written_before_the_source_column(self):
        self.run_part("batch")
        from spark.batch.bronze_to_silver import SOURCE_LABELLED

        for table in ("patients", "encounters", "quarantine"):
            self.spark.sql(f"ALTER TABLE iceberg.silver.{table} DROP COLUMN _source")
            self.spark.sql(f"ALTER TABLE iceberg.silver.{table} UNSET TBLPROPERTIES ('{SOURCE_LABELLED}')")
        self.write_stream(outpatient_visit())
        self.run_part("stream")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E-V1", "stream"), ("E000000001", "batch"), ("E000000002", "batch")])
        self.assertEqual(self.silver("patients", "patient_id", "_source"),
                         [("P-V1", "stream"), ("P000000001", "batch")])
        self.run_part("batch")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E-V1", "stream"), ("E000000001", "batch"), ("E000000002", "batch")])

    def test_stream_rerun_replaces_only_stream_rows(self):
        self.run_part("batch")
        self.write_stream(outpatient_visit("V1"))
        self.run_part("stream")
        self.write_stream(outpatient_visit("V2"))
        self.run_part("stream")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E-V2", "stream"), ("E000000001", "batch"), ("E000000002", "batch")])

    def test_batch_rerun_keeps_stream_rows(self):
        self.write_stream(outpatient_visit())
        self.run_part("batch")
        self.run_part("stream")
        self.run_part("batch")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E-V1", "stream"), ("E000000001", "batch"), ("E000000002", "batch")])

    def test_handover_replaces_batch_row(self):
        self.run_part("batch")
        self.write_stream(handover_visit())
        reports = self.run_part("stream")
        expected = [("E000000001", "stream", datetime(2026, 8, 30, 14, 22, 10), datetime(2026, 12, 11, 1, 0)),
                    ("E000000002", "batch", datetime(2026, 7, 1, 8, 0), datetime(2026, 7, 1, 9, 0))]
        columns = ("encounter_id", "_source", "admission_time", "discharge_time")
        self.assertEqual(self.silver("encounters", *columns), expected)
        self.assertEqual([r["handover_encounters"] for r in reports if r["entity"] == "encounters"], [1])
        self.run_part("batch")
        self.assertEqual(self.silver("encounters", *columns), expected)

    def test_quarantined_handover_keeps_the_batch_row(self):
        self.run_part("batch")
        self.write_stream(handover_visit(legacy="not a time"))
        self.run_part("stream")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E000000001", "batch"), ("E000000002", "batch")])
        self.assertIn("E000000001", [key for entity, key, _, source in self.quarantine()
                                     if entity == "encounters" and source == "stream"])
        self.run_part("batch")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source"),
                         [("E000000001", "batch"), ("E000000002", "batch")])

    def test_colliding_non_handover_is_quarantined(self):
        self.run_part("batch")
        at = datetime(2026, 12, 11, 5, 0, tzinfo=timezone.utc)
        base = dict(patient_id="P000000001", encounter_id="E000000002")
        self.write_stream([event("X-1", "ADMISSION", at, **base, encounter_type="inpatient", department="ICU")])
        self.run_part("stream")
        self.assertEqual(self.silver("encounters", "encounter_id", "_source", "department"),
                         [("E000000001", "batch", "INTERNAL_MEDICINE"), ("E000000002", "batch", "SURGERY")])
        self.assertIn(("encounters", "E000000002", ("KEY_EXISTS_IN_BATCH",), "stream"), self.quarantine())

    def test_stream_patient_without_gender_is_valid(self):
        self.run_part("batch")
        self.write_stream(outpatient_visit())
        self.run_part("stream")
        self.assertEqual(self.silver("patients", "patient_id", "gender", "birth_year"),
                         [("P-V1", None, 1986), ("P000000001", "M", 1950)])

    def test_batch_patient_without_gender_is_still_quarantined(self):
        self.spark.sql("DELETE FROM iceberg.bronze.patients_raw")
        self.write_batch_bronze(gender=None)
        self.run_part("batch", ("patients",))
        self.assertEqual(self.silver("patients", "patient_id"), [])
        [(entity, key, reasons, source)] = self.quarantine()
        self.assertEqual((entity, key, source), ("patients", "P000000001", "batch"))
        self.assertIn("MISSING_GENDER", reasons)

    def test_stream_quarantine_is_kept_by_batch_and_replaced_by_stream(self):
        self.run_part("batch")
        self.write_stream(outpatient_visit("V1", specialty="Khoa lạ"))
        self.run_part("stream")
        self.run_part("batch")
        self.assertIn(("encounters", "E-V1", ("UNKNOWN_DEPARTMENT",), "stream"), self.quarantine())
        self.write_stream(outpatient_visit("V2"))
        self.run_part("stream")
        self.assertNotIn("E-V1", [key for _, key, _, _ in self.quarantine()])

    def test_add_missing_columns_idempotent(self):
        from spark.common.schema_evolution import add_missing_columns

        self.spark.sql("CREATE TABLE iceberg.silver.t (id STRING) USING iceberg")
        self.assertEqual(add_missing_columns(self.spark, "iceberg.silver.t", {"_source": "STRING"}), ["_source"])
        self.assertEqual(add_missing_columns(self.spark, "iceberg.silver.t", {"_source": "STRING"}), [])
        self.assertEqual(self.spark.table("iceberg.silver.t").columns, ["id", "_source"])


if __name__ == "__main__":
    unittest.main()
