"""publish_snapshot of spark/streaming/clinical_metrics.py: atomic, replay-safe snapshot directories."""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from spark.streaming import clinical_metrics as job

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class PublishSnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[1]").appName("clinical-publish-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="clinical-publish-"))
        self.addCleanup(__import__("shutil").rmtree, self.root, True)
        self.frame = self.spark.createDataFrame([("ICU", 3), ("SURGERY", 1)], "department string, admissions int")

    def rows(self, name, batch_id):
        directory = self.root/"output"/name/("batch-%020d" % batch_id)
        return sorted((json.loads(line) for part in directory.glob("part-*.json")
                       for line in part.read_text().splitlines()), key=lambda row: row["department"])

    def test_a_batch_is_published_under_its_number_with_a_revision(self):
        job.publish_snapshot(self.frame, 7, root=self.root, name="department", revision_base=1000)
        self.assertEqual(self.rows("department", 7), [dict(department="ICU", admissions=3, revision=1007),
                                                      dict(department="SURGERY", admissions=1, revision=1007)])
        self.assertEqual([p.name for p in (self.root/"output"/"department").iterdir()], ["batch-%020d" % 7])

    def test_a_replayed_batch_is_not_written_or_sent_again(self):
        sent = []
        writer = lambda frame, batch_id, *, table: sent.append((batch_id, table))       # noqa: E731
        job.publish_snapshot(self.frame, 2, root=self.root, name="lab", revision_base=0, clickhouse_writer=writer)
        with self.assertLogs(job.LOG, "INFO") as logs:
            job.publish_snapshot(self.frame, 2, root=self.root, name="lab", revision_base=0,
                                 clickhouse_writer=writer)
        self.assertEqual(sent, [(2, "realtime_lab_metrics")])
        self.assertIn("replay=already_published", logs.output[0])

    def test_clickhouse_gets_the_same_revision_before_the_commit_marker(self):
        seen = []

        def writer(frame, batch_id, *, table):
            seen.append(({row["revision"] for row in frame.collect()}, table,
                         (self.root/"output"/"department"/("batch-%020d" % batch_id)).exists()))

        job.publish_snapshot(self.frame, 5, root=self.root, name="department", revision_base=100,
                             clickhouse_writer=writer)
        self.assertEqual(seen, [({105}, "realtime_department_metrics", False)])

    def test_a_failed_send_leaves_no_committed_batch_and_the_retry_succeeds(self):
        def failing(frame, batch_id, *, table):
            raise ConnectionError("clickhouse down")

        with self.assertRaises(ConnectionError):
            job.publish_snapshot(self.frame, 3, root=self.root, name="department", revision_base=0,
                                 clickhouse_writer=failing)
        self.assertFalse((self.root/"output"/"department"/("batch-%020d" % 3)).exists())
        job.publish_snapshot(self.frame, 3, root=self.root, name="department", revision_base=0)
        self.assertEqual(len(self.rows("department", 3)), 2)

    def test_a_leftover_pending_directory_is_replaced(self):
        pending = self.root/"output"/"lab15m"/(".pending-%020d" % 4)
        pending.mkdir(parents=True)
        (pending/"part-stale.json").write_text('{"department": "OLD", "admissions": 0, "revision": 1}\n')
        job.publish_snapshot(self.frame, 4, root=self.root, name="lab15m", revision_base=0)
        self.assertEqual([row["department"] for row in self.rows("lab15m", 4)], ["ICU", "SURGERY"])
        self.assertFalse(pending.exists())

    def test_only_metrics_with_a_serving_table_are_sent(self):
        sent = []
        job.publish_snapshot(self.frame, 1, root=self.root, name="lab15m", revision_base=0,
                             clickhouse_writer=lambda frame, batch_id, *, table: sent.append(table))
        self.assertEqual(sent, [])

    def test_unknown_metric_or_negative_batch_is_refused(self):
        for name, batch_id in (("beds", 1), ("department", -1)):
            with self.subTest(name=name, batch_id=batch_id), self.assertRaises(ValueError):
                job.publish_snapshot(self.frame, batch_id, root=self.root, name=name, revision_base=0)


if __name__ == "__main__":
    unittest.main()
