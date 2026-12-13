"""Copy/drop lifecycle and report of spark/analytics/bucketing_experiment.py with a fake catalog.

measure() is replaced by canned results, so these tests check what the job
creates, always cleans up, refuses (a changed answer) and writes to disk.
"""
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from spark.analytics import bucketing_experiment as job


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class FakeSpark:
    def __init__(self, namespaces=("silver",), other_tables=()):
        self.statements = []
        self.namespaces = set(namespaces)
        self.tables = set(other_tables)
        self.conf = SimpleNamespace(set=lambda key, value: self.settings.__setitem__(key, value))
        self.settings = {}

    def sql(self, statement):
        self.statements.append(statement)
        if statement.startswith("CREATE NAMESPACE"):
            self.namespaces.add("experiments")
        elif statement.startswith("CREATE TABLE"):
            self.tables.add(statement.split()[2])
        elif statement.startswith("DROP TABLE"):
            self.tables.discard(statement.split()[4])
        elif statement == "SHOW NAMESPACES IN iceberg":
            return Result([(name,) for name in sorted(self.namespaces)])
        elif statement.startswith("SHOW TABLES IN"):
            return Result([(t,) for t in sorted(self.tables) if t.startswith(job.NAMESPACE + ".")])
        elif statement.startswith("DROP NAMESPACE"):
            self.namespaces.discard("experiments")
        return Result([])

    def table(self, name):
        return SimpleNamespace(count=lambda: {"iceberg.silver.lab_results": 120, "iceberg.silver.vitals": 80}[name])


def measured(exchanges, answer=None):
    result = dict(shuffle_exchanges=exchanges, seconds=[0.2, 0.1], best_seconds=0.1,
                  result=answer or dict(pairs=10, abnormal_pairs=2, mean_heart_rate=80.0))
    return result, f"plan with {exchanges} exchanges"


class LifecycleTests(unittest.TestCase):
    def test_copies_are_bucketed_on_encounter_id(self):
        spark = FakeSpark()
        created = job.create_bucketed(spark, 8)
        self.assertEqual(created, {"lab_results": "iceberg.experiments.lab_results_bucketed",
                                   "vitals": "iceberg.experiments.vitals_bucketed"})
        creates = [s for s in spark.statements if s.startswith("CREATE TABLE")]
        self.assertEqual(len(creates), 2)
        self.assertTrue(all("PARTITIONED BY (bucket(8, encounter_id))" in s for s in creates))
        self.assertIn("AS SELECT * FROM iceberg.silver.lab_results", creates[0])

    def test_drop_removes_the_namespace_only_when_it_is_empty(self):
        spark = FakeSpark()
        job.create_bucketed(spark, 4)
        job.drop_bucketed(spark)
        self.assertNotIn("experiments", spark.namespaces)
        spark = FakeSpark(other_tables={"iceberg.experiments.someone_elses"})
        job.create_bucketed(spark, 4)
        job.drop_bucketed(spark)
        self.assertIn("experiments", spark.namespaces)
        self.assertEqual(spark.tables, {"iceberg.experiments.someone_elses"})

    def test_drop_after_a_partial_create_does_not_fail(self):
        spark = FakeSpark()
        job.drop_bucketed(spark)        # nothing was created: the namespace does not exist
        self.assertFalse(any(s.startswith("DROP NAMESPACE") for s in spark.statements))


class RunTests(unittest.TestCase):
    def test_report_records_the_removed_exchange_and_writes_plans(self):
        spark = FakeSpark()
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(
                job, "measure", side_effect=[measured(2), measured(0)]):
            report = job.run(spark, buckets=16, repeats=2, output_dir=tmp)
            saved = json.loads((Path(tmp)/"bucketing.json").read_text())
            plain_plan = (Path(tmp)/"bucketing-plain-plan.txt").read_text()
        self.assertTrue(report["exchange_removed"])
        self.assertEqual(report["rows"], {"lab_results": 120, "vitals": 80})
        self.assertEqual(spark.settings, job.SPJ_SETTINGS)
        self.assertNotIn("plans", saved)
        self.assertEqual(plain_plan, "plan with 2 exchanges")
        self.assertFalse(spark.tables)                      # copies dropped without --keep

    def test_a_changed_answer_fails_after_cleaning_up(self):
        spark = FakeSpark()
        other = dict(pairs=11, abnormal_pairs=2, mean_heart_rate=80.0)
        with mock.patch.object(job, "measure", side_effect=[measured(2), measured(0, other)]):
            with self.assertRaisesRegex(RuntimeError, "bucketed join changed the answer"):
                job.run(spark)
        self.assertFalse(spark.tables)

    def test_an_error_while_measuring_still_drops_the_copies(self):
        spark = FakeSpark()
        with mock.patch.object(job, "measure", side_effect=RuntimeError("executor lost")):
            with self.assertRaisesRegex(RuntimeError, "executor lost"):
                job.run(spark)
        self.assertFalse(spark.tables)
        self.assertNotIn("experiments", spark.namespaces)

    def test_keep_leaves_the_copies_for_inspection(self):
        spark = FakeSpark()
        with mock.patch.object(job, "measure", side_effect=[measured(2), measured(2)]):
            report = job.run(spark, keep=True)
        self.assertFalse(report["exchange_removed"])
        self.assertEqual(len(spark.tables), 2)
        self.assertTrue(report["kept_tables"])

    def test_args_are_bounded(self):
        self.assertEqual((job.parse_args([]).buckets, job.parse_args([]).repeats), (16, 3))
        for bad in (["--buckets", "1"], ["--buckets", "512"], ["--repeats", "0"], ["--repeats", "11"]):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                job.parse_args(bad)


if __name__ == "__main__":
    unittest.main()
