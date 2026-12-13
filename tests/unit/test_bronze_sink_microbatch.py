"""write_microbatch / ensure_tables of spark/streaming/bronze_sink.py on local Spark, MERGE captured.

Local Spark has no Iceberg catalog, so SparkSession.sql is wrapped: a MERGE is
recorded together with the rows of the temp view it reads, everything else
runs normally. That checks the split into Bronze and quarantine, the
deduplication by Kafka coordinates and the pruning ranges without a catalog.
"""
import importlib.util
import unittest
from datetime import datetime, timezone
from unittest import mock

from spark.streaming import bronze_sink as sink

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
SCHEMA = ("topic string, partition int, offset long, timestamp timestamp, value string, event_id string, "
          "event_time timestamp, source string, version int, validation_error string")
T0 = datetime(2026, 12, 13, 3, 0, tzinfo=timezone.utc)


class EnsureTablesTests(unittest.TestCase):
    def test_creates_the_namespace_and_both_tables_in_the_given_catalog(self):
        statements = []
        spark = mock.Mock(sql=statements.append)
        sink.ensure_tables(spark, catalog="lake")
        self.assertEqual(statements[0], "CREATE NAMESPACE IF NOT EXISTS lake.bronze")
        creates = [s for s in statements if s.startswith("CREATE TABLE")]
        self.assertEqual(len(creates), 2)
        self.assertTrue(any("lake.bronze.stream_events_raw" in s for s in creates))
        self.assertTrue(any("lake.bronze.stream_events_quarantine" in s for s in creates))
        self.assertFalse(any("iceberg.bronze." in s for s in statements))

    def test_rejects_an_unsafe_catalog_name_before_any_sql(self):
        spark = mock.Mock()
        with self.assertRaises(ValueError):
            sink.ensure_tables(spark, catalog="iceberg; DROP")
        spark.sql.assert_not_called()


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class WriteMicrobatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("bronze-sink-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, rows):
        return self.spark.createDataFrame(rows, SCHEMA)

    def write(self, rows, batch_id=3):
        """Run write_microbatch and return [(merge statement, rows of its view)]."""
        from pyspark.sql import SparkSession

        original = SparkSession.sql
        merges = []

        def sql(session, statement, *args, **kwargs):
            if statement.startswith("MERGE INTO"):
                view = statement.split(" USING ", 1)[1].split()[0]
                merges.append((statement, [r.asDict() for r in original(session, f"SELECT * FROM {view}")
                                           .orderBy("_kafka_partition", "_kafka_offset").collect()]))
                return None
            return original(session, statement, *args, **kwargs)

        with mock.patch.object(SparkSession, "sql", sql):
            sink.write_microbatch(self.frame(rows), batch_id)
        return merges

    def event(self, partition, offset, error=None, event_id=None):
        return ("hospital.events", partition, offset, T0, f'{{"n": {offset}}}', event_id or f"e{offset}", T0,
                "simulator", 1, error)

    def test_valid_and_invalid_records_go_to_their_own_table(self):
        merges = self.write([self.event(0, 10), self.event(0, 11, error="MISSING_EVENT_TIME"), self.event(1, 5)])
        targets = [statement.split()[2] for statement, _ in merges]
        self.assertEqual(targets, ["iceberg.bronze.stream_events_raw", "iceberg.bronze.stream_events_quarantine"])
        valid, invalid = (rows for _, rows in merges)
        self.assertEqual([(r["_kafka_partition"], r["_kafka_offset"]) for r in valid], [(0, 10), (1, 5)])
        self.assertEqual(invalid[0]["error_reason"], "MISSING_EVENT_TIME")
        self.assertNotIn("error_reason", valid[0])
        self.assertEqual(bytes(valid[0]["raw_payload"]), b'{"n": 10}')          # original bytes kept
        self.assertEqual({r["_batch_id"] for r in valid + invalid}, {3})

    def test_a_replayed_kafka_record_is_written_once_but_equal_event_ids_are_kept(self):
        rows = [self.event(0, 10), self.event(0, 10), self.event(0, 12, event_id="e10")]
        (statement, valid), = self.write(rows)
        self.assertEqual([r["_kafka_offset"] for r in valid], [10, 12])
        self.assertEqual({r["_event_id"] for r in valid}, {"e10"})

    def test_merge_prunes_by_the_offset_range_of_each_partition(self):
        (statement, _), = self.write([self.event(0, 10), self.event(0, 14), self.event(2, 7)])
        self.assertIn("t._kafka_partition = 0 AND t._kafka_offset BETWEEN 10 AND 14", statement)
        self.assertIn("t._kafka_partition = 2 AND t._kafka_offset BETWEEN 7 AND 7", statement)
        self.assertTrue(statement.endswith("WHEN NOT MATCHED THEN INSERT *"))

    def test_an_all_valid_batch_does_not_touch_quarantine(self):
        merges = self.write([self.event(0, 1)])
        self.assertEqual(len(merges), 1)
        self.assertIn("stream_events_raw", merges[0][0])

    def test_an_empty_batch_writes_nothing(self):
        self.assertEqual(self.write([]), [])

    def test_rejects_bad_input_before_writing(self):
        with self.assertRaisesRegex(ValueError, "batch_id must be nonnegative"):
            self.write([self.event(0, 1)], batch_id=-1)
        with self.assertRaisesRegex(ValueError, "topic, partition, and offset are required"):
            self.write([self.event(0, 1), ("hospital.events", None, 2, T0, "{}", "e2", T0, "s", 1, None)])
        with self.assertRaisesRegex(ValueError, "streaming input missing: validation_error"):
            sink.write_microbatch(self.frame([self.event(0, 1)]).drop("validation_error"), 0)


if __name__ == "__main__":
    unittest.main()
