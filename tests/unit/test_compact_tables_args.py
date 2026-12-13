"""Arguments, guards and rewrite verification of spark/batch/compact_tables.py without Iceberg.

The end-to-end compaction runs in test_compact_live.py (RUN_ICEBERG_TESTS=1);
these checks run in every `make test`.
"""
import unittest
from unittest import mock

from spark.batch import compact_tables as job


class FakeConf:
    def __init__(self, values=None):
        self.values = dict(values or {})

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value

    def unset(self, key):
        self.values.pop(key, None)


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


class FakeSpark:
    def __init__(self, conf=None, exists=True, rewrites=()):
        self.conf = FakeConf(conf)
        self.catalog = mock.Mock()
        self.catalog.tableExists.return_value = exists
        self.rewrites = list(rewrites)
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        if "operation = 'replace'" in statement:
            return Result(self.rewrites)
        raise AssertionError(f"unexpected statement: {statement}")


class ArgumentTests(unittest.TestCase):
    def test_default_is_the_raw_stream_table(self):
        args = job.parse_args([])
        self.assertEqual((args.tables, args.live, args.rewrite_all, args.target_mb),
                         (["iceberg.bronze.stream_events_raw"], False, False, 128))

    def test_live_defaults_to_every_append_only_table(self):
        self.assertEqual(job.parse_args(["--live"]).tables, list(job.STREAM_APPEND_TABLES))

    def test_live_refuses_a_table_the_stream_updates_in_place(self):
        with self.assertRaises(SystemExit):
            job.parse_args(["--live", "--table", "iceberg.silver.realtime_encounters"])

    def test_explicit_tables_are_kept_in_order(self):
        args = job.parse_args(["--live", "--table", "iceberg.silver.realtime_events",
                               "--table", "iceberg.bronze.stream_events_raw"])
        self.assertEqual(args.tables, ["iceberg.silver.realtime_events", "iceberg.bronze.stream_events_raw"])


class GuardTests(unittest.TestCase):
    def test_check_table_accepts_only_simple_identifiers(self):
        job._check_table("iceberg.gold.department_daily_metrics")
        for bad in ("iceberg.gold.x; DROP TABLE y", "other.gold.x", "iceberg.experiments.x", "iceberg.gold.1x"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                job._check_table(bad)

    def test_target_size_is_bounded_before_touching_the_table(self):
        for size in (4, 2048):
            for compact in (job.compact, job.compact_live):
                with self.subTest(size=size, compact=compact.__name__), self.assertRaises(ValueError):
                    compact(None, "iceberg.bronze.stream_events_raw", target_mb=size)

    def test_live_compaction_skips_a_table_that_does_not_exist_yet(self):
        spark = FakeSpark(exists=False)
        report = job.compact_live(spark, "iceberg.silver.realtime_events")
        self.assertEqual(report["skipped"], "table does not exist")
        self.assertEqual(spark.statements, [])

    def test_row_reader_restores_the_vectorization_setting(self):
        key = "spark.sql.iceberg.vectorization.enabled"
        for previous in (None, "true"):
            spark = FakeSpark(conf={} if previous is None else {key: previous})
            with self.subTest(previous=previous):
                with job._row_reader(spark):
                    self.assertEqual(spark.conf.get(key), "false")
                self.assertEqual(spark.conf.get(key), previous)

    def test_row_reader_restores_the_setting_after_an_error(self):
        spark = FakeSpark(conf={"spark.sql.iceberg.vectorization.enabled": "true"})
        with self.assertRaises(RuntimeError), job._row_reader(spark):
            raise RuntimeError("rewrite failed")
        self.assertEqual(spark.conf.get("spark.sql.iceberg.vectorization.enabled"), "true")


class VerifyRewriteTests(unittest.TestCase):
    def test_compares_each_rewrite_with_its_parent(self):
        spark = FakeSpark(rewrites=[dict(snapshot_id=11, parent_id=10), dict(snapshot_id=21, parent_id=20)])
        same = {10: (5, "c"), 11: (5, "c"), 20: (7, "d"), 21: (7, "d")}
        with mock.patch.object(job, "_rows", side_effect=lambda _s, _t, snap: same[snap]) as rows:
            self.assertEqual(job.verify_rewrites(spark, "iceberg.silver.realtime_events", since=9), 2)
        self.assertEqual(rows.call_count, 4)
        self.assertIn("WHERE snapshot_id = 9", spark.statements[0])

    def test_without_a_start_snapshot_every_rewrite_is_checked(self):
        spark = FakeSpark(rewrites=[])
        self.assertEqual(job.verify_rewrites(spark, "iceberg.silver.realtime_events", since=None), 0)
        self.assertNotIn("committed_at >", spark.statements[0])

    def test_a_rewrite_that_changes_the_checksum_fails(self):
        spark = FakeSpark(rewrites=[dict(snapshot_id=11, parent_id=10)])
        changed = {10: (5, "c"), 11: (5, "other")}
        with mock.patch.object(job, "_rows", side_effect=lambda _s, _t, snap: changed[snap]):
            with self.assertRaisesRegex(RuntimeError, "rewrite 11 changed rows or checksum"):
                job.verify_rewrites(spark, "iceberg.silver.realtime_events", since=None)


if __name__ == "__main__":
    unittest.main()
