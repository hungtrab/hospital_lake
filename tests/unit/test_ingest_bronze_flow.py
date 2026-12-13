"""ingest_bronze end to end on local Spark with an in-memory Bronze target (no Iceberg catalog).

The session wrapper keeps each Bronze table as a DataFrame and DataFrame.writeTo
is patched to append to it, so the preflight, the first write, the idempotent
retry, the changed-input refusal and the optional encounter columns all run
through the real job code.
"""
import importlib.util
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from spark.batch import ingest_bronze as job

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
T0 = datetime(2026, 12, 13, 3, 0, tzinfo=timezone.utc)
METADATA = "_source string, _ingested_at timestamp, _batch_id string, _event_id string, _schema_version int"
PATIENTS = "patient_id string, gender string, birth_year int, city string, created_at timestamp"
ENCOUNTERS = ("encounter_id string, patient_id string, encounter_type string, department string, "
              "admission_time timestamp, discharge_time timestamp, status string")


class Lake:
    """Wraps a real local SparkSession; Bronze tables live in self.tables."""

    def __init__(self, spark, schemas, provider="iceberg"):
        self.spark = spark
        self.read = spark.read
        self.provider = provider
        self.tables = {name: spark.createDataFrame([], schema) for name, schema in schemas.items()}
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.tables)
        self.writes = []

    def sql(self, statement):
        assert statement.startswith("DESCRIBE TABLE EXTENDED"), statement
        return SimpleNamespace(collect=lambda: [SimpleNamespace(col_name="Provider", data_type=self.provider)])

    def table(self, name):
        return self.tables[name]

    def writer(self, frame, name):
        lake = self

        class Writer:
            def option(self, key, value):
                lake.writes.append((name, key, value))
                return self

            def append(self):
                rows = frame.collect()          # materialise before the target changes
                lake.tables[name] = lake.tables[name].unionByName(lake.spark.createDataFrame(rows, frame.schema))
        return Writer()


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class IngestBronzeFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("ingest-bronze-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="ingest-bronze-"))
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))

    def write_input(self, directory, entity, rows, schema):
        self.spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(
            str(self.tmp/directory/f"{entity}.parquet"))
        return self.tmp/directory

    def patients(self, directory="in", rows=None):
        rows = rows or [("P1", "F", 1980, "Hanoi", T0), ("P2", "M", 1975, "Hue", T0), ("P2", "M", 1975, "Hue", T0)]
        return self.write_input(directory, "patients", rows, PATIENTS)

    def lake(self, provider="iceberg"):
        return Lake(self.spark, {"iceberg.bronze.patients_raw": f"{PATIENTS}, {METADATA}",
                                 "iceberg.bronze.encounters_raw": f"{ENCOUNTERS}, diagnosis_code string, "
                                                                  f"urgent boolean, {METADATA}"}, provider)

    def ingest(self, lake, input_dir, batch_id, entities=("patients",)):
        frame_class = type(self.spark.range(1))       # pyspark 4 implements writeTo on a DataFrame subclass
        with mock.patch.object(frame_class, "writeTo", lambda frame, name: lake.writer(frame, name)):
            return job.ingest_bronze(lake, input_dir, batch_id, entities)

    def test_first_run_appends_raw_rows_with_ingestion_metadata(self):
        lake = self.lake()
        report, = self.ingest(lake, self.patients(), "batch-1")
        self.assertEqual((report["status"], report["input_rows"], report["output_rows"]), ("written", 3, 3))
        rows = lake.tables["iceberg.bronze.patients_raw"].collect()
        self.assertEqual(len(rows), 3)                          # Bronze keeps the duplicate row
        self.assertEqual({(r["_batch_id"], r["_schema_version"], r["_event_id"]) for r in rows},
                         {("batch-1", 1, None)})
        self.assertTrue(all(r["_source"].endswith(".parquet") and "patients.parquet" in r["_source"] for r in rows))
        self.assertIn(("iceberg.bronze.patients_raw", "fanout-enabled", "false"), lake.writes)

    def test_retrying_the_same_batch_writes_nothing(self):
        lake = self.lake()
        source = self.patients()
        self.ingest(lake, source, "batch-1")
        report, = self.ingest(lake, source, "batch-1")
        self.assertEqual((report["status"], report["output_rows"]), ("skipped", 0))
        self.assertEqual(lake.tables["iceberg.bronze.patients_raw"].count(), 3)

    def test_a_changed_input_under_an_old_batch_id_is_refused(self):
        lake = self.lake()
        self.ingest(lake, self.patients(), "batch-1")
        changed = self.patients("changed", [("P1", "F", 1980, "Hanoi", T0), ("P2", "M", 1975, "Hue", T0)])
        with self.assertLogs(job.LOGGER, "ERROR") as logs, self.assertRaisesRegex(
                ValueError, "already exists with different raw rows"):
            self.ingest(lake, changed, "batch-1")
        self.assertIn('"phase": "ingest"', logs.output[0])
        report, = self.ingest(lake, changed, "batch-2")       # a new batch ID is accepted
        self.assertEqual(report["status"], "written")

    def test_an_empty_input_is_reported_as_empty(self):
        lake = self.lake()
        source = self.write_input("empty", "patients", [], PATIENTS)
        report, = self.ingest(lake, source, "batch-0")
        self.assertEqual((report["status"], report["input_rows"]), ("empty", 0))

    def test_missing_optional_encounter_columns_are_read_as_null(self):
        lake = self.lake()
        source = self.write_input("enc", "encounters", [("E1", "P1", "icu", "ICU", T0, T0, "discharged")], ENCOUNTERS)
        self.ingest(lake, source, "batch-1", entities=("encounters",))
        row, = lake.tables["iceberg.bronze.encounters_raw"].collect()
        self.assertEqual((row["encounter_id"], row["diagnosis_code"], row["urgent"]), ("E1", None, None))

    def test_preflight_fails_before_any_table_is_written(self):
        lake = self.lake()
        del lake.tables["iceberg.bronze.encounters_raw"]
        source = self.patients()
        self.write_input("in", "encounters", [("E1", "P1", "icu", "ICU", T0, T0, "discharged")], ENCOUNTERS)
        with self.assertLogs(job.LOGGER, "ERROR") as logs, self.assertRaisesRegex(ValueError, "Missing iceberg"):
            self.ingest(lake, source, "batch-1", entities=("patients", "encounters"))
        self.assertIn('"phase": "preflight"', logs.output[0])
        self.assertEqual(lake.tables["iceberg.bronze.patients_raw"].count(), 0)

    def test_a_non_iceberg_target_is_refused(self):
        with self.assertLogs(job.LOGGER, "ERROR"), self.assertRaisesRegex(ValueError, "must be an Iceberg table"):
            self.ingest(self.lake(provider="parquet"), self.patients(), "batch-1")

    def test_arguments_are_checked_first(self):
        lake = self.lake()
        for batch_id, entities in (("  ", ("patients",)), ("b", ()), ("b", ("patients", "patients")),
                                   ("b", ("doctors",))):
            with self.subTest(batch_id=batch_id, entities=entities), self.assertRaises(ValueError):
                job.ingest_bronze(lake, self.tmp, batch_id, entities)


if __name__ == "__main__":
    unittest.main()
