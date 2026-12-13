"""Shard upload, day ranges and the driver summary of spark/batch/generate_distributed.py.

MinIO is replaced by Arrow's local filesystem and the Spark context by a small
fake that runs the tasks in-process, so the layout <target>/<entity>/part-<shard>
and the summary can be checked without services.
"""
import datetime as dt
import io
import json
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import pyarrow.parquet as pq

from spark.batch import generate_distributed as job


class DayShardTests(unittest.TestCase):
    def test_days_are_split_into_ranges_that_cover_every_day_once(self):
        shards = job.day_shards(dt.date(2025, 1, 1), dt.date(2025, 1, 10), 4)
        self.assertEqual([(s["first"], s["last"]) for s in shards],
                         [("2025-01-01", "2025-01-04"), ("2025-01-05", "2025-01-08"), ("2025-01-09", "2025-01-10")])
        self.assertEqual([s["shard"] for s in shards], [0, 1, 2])

    def test_a_single_day_is_one_shard(self):
        self.assertEqual(job.day_shards(dt.date(2025, 3, 1), dt.date(2025, 3, 1), 30),
                         [dict(shard=0, first="2025-03-01", last="2025-03-01")])

    def test_invalid_ranges_are_rejected(self):
        for first, last, days in ((dt.date(2025, 2, 1), dt.date(2025, 1, 1), 5), (dt.date(2025, 1, 1),
                                                                                   dt.date(2025, 1, 2), 0)):
            with self.subTest(first=first, last=last, days=days), self.assertRaises(ValueError):
                job.day_shards(first, last, days)

    def test_shard_plan_rejects_non_positive_sizes(self):
        for args in ((0, 10, 1), (10, 0, 1), (10, 5, 1, -1)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                job.shard_plan(*args)


class WriteShardTests(unittest.TestCase):
    def test_a_shard_uploads_six_entity_files_under_its_number(self):
        from pyarrow import fs

        task = job.shard_plan(30, 30, 5)[0]
        with TemporaryDirectory() as tmp, mock.patch.object(job, "object_store", fs.LocalFileSystem):
            for entity in job.ENTITIES:     # object stores have no directories; a local disk needs them
                (Path(tmp)/"landing/batch-1"/entity).mkdir(parents=True)
            with redirect_stdout(io.StringIO()):
                result = job.write_shard(task, f"file://{tmp}/landing/batch-1")
            files = sorted(str(path.relative_to(tmp)) for path in Path(tmp).rglob("*.parquet"))
            patients = pq.read_table(Path(tmp)/"landing/batch-1/patients/part-00000.parquet")
            uploaded = sum((Path(tmp)/name).stat().st_size for name in files)
        self.assertEqual(files, [f"landing/batch-1/{entity}/part-00000.parquet" for entity in sorted(job.ENTITIES)])
        self.assertEqual(patients.num_rows, 30)
        self.assertEqual(result["shard"], 0)
        self.assertEqual(result["bytes"], uploaded)
        self.assertGreater(result["rows"], 30)          # patients plus their visits, labs, ...


class FakeRDD:
    def __init__(self, items):
        self.items = items

    def map(self, function):
        return FakeRDD([function(item) for item in self.items])

    def collect(self):
        return self.items


class RunShardsTests(unittest.TestCase):
    def fake_spark(self):
        context = mock.Mock()
        context.parallelize.side_effect = lambda items, slices: FakeRDD(list(items))
        return mock.Mock(sparkContext=context)

    def test_the_driver_sums_rows_and_bytes_and_reports_the_slowest_shard(self):
        spark = self.fake_spark()
        targets = []

        def write(task, target):
            targets.append(target)
            return dict(shard=task["shard"], rows=10 * (task["shard"] + 1), bytes=100, seconds=task["shard"] + 0.5)

        with mock.patch.object(job, "_clear_target") as clear, redirect_stdout(io.StringIO()) as out:
            summary = job._run_shards(spark, job.shard_plan(25, 10, 1), write, "s3a://landing/", "b-7")
        clear.assert_called_once_with(spark, "s3a://landing/b-7")
        spark.sparkContext.parallelize.assert_called_once()
        self.assertEqual(spark.sparkContext.parallelize.call_args.args[1], 3)     # one Spark task per shard
        self.assertEqual(set(targets), {"s3a://landing/b-7"})
        self.assertEqual((summary["shards"], summary["rows"], summary["bytes"], summary["slowest_shard_seconds"]),
                         (3, 60, 300, 2.5))
        self.assertEqual(json.loads(out.getvalue())["phase"], "distributed_generate")

    def test_history_tasks_carry_the_admissions_scale_and_end_day(self):
        spark = self.fake_spark()
        seen = []
        with mock.patch.object(job, "_clear_target"), mock.patch.object(
                job, "write_history_shard", side_effect=lambda task, target: seen.append(task) or dict(
                    shard=task["shard"], rows=1, bytes=1, seconds=1.0)), redirect_stdout(io.StringIO()):
            job.generate_history(spark, admissions="s3a://w/admissions", first=dt.date(2025, 1, 1),
                                 last=dt.date(2025, 1, 20), days_per_shard=10, seed=3, scale=2,
                                 landing_uri="s3a://landing", batch_id="h-1")
        self.assertEqual(len(seen), 2)
        self.assertEqual({(t["admissions"], t["history_end"], t["seed"], t["scale"]) for t in seen},
                         {("s3a://w/admissions", "2025-01-20", 3, 2)})


class ClearTargetTests(unittest.TestCase):
    def test_an_earlier_run_of_the_same_batch_is_removed(self):
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
        self.addCleanup(spark.stop)
        with TemporaryDirectory() as tmp:
            stale = Path(tmp)/"batch-1"/"patients"
            stale.mkdir(parents=True)
            (stale/"part-00009.parquet").write_bytes(b"old")
            job._clear_target(spark, f"file://{tmp}/batch-1")
            self.assertFalse((Path(tmp)/"batch-1").exists())
            job._clear_target(spark, f"file://{tmp}/batch-1")      # nothing there: no error


if __name__ == "__main__":
    unittest.main()
