"""Compaction of append-only stream tables while writers keep appending (local Iceberg).

Needs its own JVM with the Iceberg runtime, so it runs only with RUN_ICEBERG_TESTS=1:
``make test-silver-parts``.
"""
import importlib.util
import os
import shutil
import tempfile
import unittest


@unittest.skipUnless(importlib.util.find_spec("pyspark") and os.environ.get("RUN_ICEBERG_TESTS") == "1",
                     "set RUN_ICEBERG_TESTS=1 (make test-silver-parts)")
class CompactLiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.warehouse = tempfile.mkdtemp(prefix="hospital-compact-live-")
        cls.spark = (SparkSession.builder.master("local[2]").appName("compact-live-test")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.0")
                     .config("spark.sql.extensions",
                             "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                     .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
                     .config("spark.sql.catalog.iceberg.type", "hadoop")
                     .config("spark.sql.catalog.iceberg.warehouse", cls.warehouse).getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.warehouse, ignore_errors=True)

    def append(self, table, start, count):
        from pyspark.sql import functions as F
        (self.spark.range(start, start + count).coalesce(1).withColumn("event_id", F.concat(F.lit("ev-"), F.col("id")))
         .writeTo(table).append())

    def make_small_files(self, table, files=6):
        self.spark.sql(f"DROP TABLE IF EXISTS {table}")
        self.spark.sql(f"CREATE TABLE {table} (id BIGINT, event_id STRING) USING iceberg")
        for index in range(files):  # one commit per micro-batch, like the stream
            self.append(table, index * 10, 10)

    def test_small_files_are_merged_and_each_rewrite_keeps_its_rows(self):
        from spark.batch.compact_tables import compact_live

        table = "iceberg.silver.realtime_events_fixture"
        self.make_small_files(table)
        report = compact_live(self.spark, table, target_mb=8)
        self.assertEqual(report["before"]["files"], 6)
        self.assertEqual(report["after"]["files"], 1)
        self.assertEqual(report["verified_rewrites"], 1)
        self.assertEqual(self.spark.table(table).count(), 60)

    def test_appends_after_the_start_do_not_fail_the_check(self):
        from spark.batch.compact_tables import current_snapshot_id, verify_rewrites

        table = "iceberg.silver.realtime_rejected_fixture"
        self.make_small_files(table)
        start = current_snapshot_id(self.spark, table)
        self.spark.sql(f"CALL iceberg.system.rewrite_data_files(table => '{table[len('iceberg.'):]}', "
                       "options => map('min-input-files','2'))").collect()
        self.append(table, 1000, 5)  # the stream commits again after the rewrite
        self.assertEqual(verify_rewrites(self.spark, table, start), 1)
        self.assertEqual(self.spark.table(table).count(), 65)

    def add_trino_file(self, table, folder_name):
        """Add one Parquet file with the string encoding Trino's OPTIMIZE wrote on GKE."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        folder = os.path.join(self.warehouse, folder_name)
        os.makedirs(folder)
        pq.write_table(pa.table({"id": pa.array(range(500, 510), pa.int64()),
                                 "event_id": [f"ev-{i}" for i in range(500, 510)]}),
                       os.path.join(folder, "part-0.parquet"), use_dictionary=False,
                       data_page_version="2.0", column_encoding={"event_id": "DELTA_LENGTH_BYTE_ARRAY"})
        self.spark.sql(f"CALL iceberg.system.add_files(table => '{table[len('iceberg.'):]}', "
                       f"source_table => '`parquet`.`{folder}`')").collect()

    def test_lone_trino_file_needs_rewrite_all(self):
        # A partition whose only file came from Trino has nothing to merge, so the default skips it.
        from spark.batch.compact_tables import compact_live

        table = "iceberg.silver.lone_trino_fixture"
        self.make_small_files(table, files=0)
        self.add_trino_file(table, "lone-trino-file")
        self.assertEqual(compact_live(self.spark, table, target_mb=8)["verified_rewrites"], 0)
        with self.assertRaisesRegex(Exception, "Cannot support vectorized reads"):
            self.spark.table(table).collect()
        report = compact_live(self.spark, table, target_mb=8, rewrite_all=True)
        self.assertEqual((report["after"]["files"], report["verified_rewrites"]), (1, 1))
        self.assertEqual(len(self.spark.table(table).collect()), 10)

    def test_files_with_trino_encodings_are_rewritten(self):
        # Iceberg's vectorized Spark reader rejects them, so compaction failed on silver.realtime_events.
        from spark.batch.compact_tables import compact_live

        table = "iceberg.silver.trino_written_fixture"
        self.make_small_files(table, files=3)
        self.add_trino_file(table, "trino-files")
        with self.assertRaisesRegex(Exception, "Cannot support vectorized reads"):
            self.spark.table(table).collect()
        setting = "spark.sql.iceberg.vectorization.enabled"
        self.assertIsNone(self.spark.conf.get(setting, None))
        report = compact_live(self.spark, table, target_mb=8)
        self.assertEqual((report["after"]["files"], report["verified_rewrites"]), (1, 1))
        self.assertIsNone(self.spark.conf.get(setting, None))  # other steps keep the default reader
        self.assertEqual(len(self.spark.table(table).collect()), 40)  # readable by the default reader again

    def test_missing_table_is_skipped(self):
        from spark.batch.compact_tables import compact_live

        report = compact_live(self.spark, "iceberg.silver.not_created_yet")
        self.assertEqual(report["skipped"], "table does not exist")


if __name__ == "__main__":
    unittest.main()
