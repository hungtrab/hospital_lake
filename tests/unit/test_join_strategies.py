"""Broadcast vs sort-merge and the three join orders in spark/analytics/join_strategies.py on local Spark."""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from spark.analytics import join_strategies as job

HAS_SPARK = importlib.util.find_spec("pyspark") is not None

SORT_MERGE_PLAN = """== Physical Plan ==
AdaptiveSparkPlan (14)
+- HashAggregate (13)
   +- Exchange (12)
      +- SortMergeJoin Inner (9)

(4) Exchange
Arguments: hashpartitioning(encounter_id#1, 8), ENSURE_REQUIREMENTS, [plan_id=10]

(8) Exchange
Arguments: hashpartitioning(encounter_id#5, 8), ENSURE_REQUIREMENTS, [plan_id=11]

(9) SortMergeJoin
Left keys [1]: [encounter_id#1]

(12) Exchange
Arguments: hashpartitioning(department#6, 8), ENSURE_REQUIREMENTS, [plan_id=12]
"""

BROADCAST_PLAN = """(5) BroadcastExchange
Arguments: HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=20]

(6) BroadcastHashJoin
Left keys [1]: [encounter_id#1]

(8) Exchange
Arguments: hashpartitioning(department#6, 8), ENSURE_REQUIREMENTS, [plan_id=21]
"""


class PlanSummary(unittest.TestCase):
    def test_counts_nodes_of_a_sort_merge_plan(self):
        # The tree at the top repeats node names without "(n) " at line start: not counted twice.
        self.assertEqual(job.plan_summary(SORT_MERGE_PLAN),
                         dict(sort_merge_joins=1, broadcast_hash_joins=0, shuffle_exchanges=3,
                              broadcast_exchanges=0))

    def test_broadcast_exchange_is_not_a_shuffle(self):
        self.assertEqual(job.plan_summary(BROADCAST_PLAN),
                         dict(sort_merge_joins=0, broadcast_hash_joins=1, shuffle_exchanges=1,
                              broadcast_exchanges=1))


class Helpers(unittest.TestCase):
    def test_check_same_names_the_variant_that_differs(self):
        same = {"a": dict(answer=[{"n": 1}]), "b": dict(answer=[{"n": 1}])}
        job.check_same("demo", same)
        with self.assertRaisesRegex(RuntimeError, r"demo: variants \['c'\]"):
            job.check_same("demo", dict(same, c=dict(answer=[{"n": 2}])))

    def test_args(self):
        args = job.parse_args([])
        self.assertEqual((args.repeats, args.parquet_dir, args.department), (3, None, None))
        with self.assertRaises(SystemExit):
            job.parse_args(["--repeats", "0"])


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class SparkJoins(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("join-strategies-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())
        encounters = [("e1", "ICU"), ("e2", "ICU"), ("e3", "SURGERY"), ("e4", None)]
        # e1: 2 labs (1 abnormal) x 3 vitals; e2: 1 lab x 1 vital (no heart rate); e3: 1 lab x 2 vitals.
        labs = [("l1", "e1", True), ("l2", "e1", False), ("l3", "e2", True), ("l4", "e3", False),
                ("l5", "e4", True), ("l6", "missing", True)]
        vitals = [("v1", "e1", 80), ("v2", "e1", 90), ("v3", "e1", 100), ("v4", "e2", None),
                  ("v5", "e3", 70), ("v6", "e3", 75)]
        cls.tables = dict(
            encounters=cls.spark.createDataFrame(encounters, "encounter_id string, department string"),
            lab_results=cls.spark.createDataFrame(labs, "lab_result_id string, encounter_id string, "
                                                        "is_abnormal boolean"),
            vitals=cls.spark.createDataFrame(vitals, "measurement_id string, encounter_id string, "
                                                     "heart_rate int"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frames(self):
        return self.tables["lab_results"], self.tables["vitals"], self.tables["encounters"]

    def test_labs_per_department_ignores_unknown_departments(self):
        labs, _, encounters = self.frames()
        for hinted in (False, True):
            rows = {row["department"]: (row["lab_results"], row["abnormal_results"])
                    for row in job.labs_per_department(labs, encounters, broadcast=hinted).collect()}
            self.assertEqual(rows, {"ICU": (3, 2), "SURGERY": (1, 0)})

    def test_broadcast_hint_removes_the_shuffle_of_both_sides(self):
        labs, _, encounters = self.frames()
        with job.spark_conf(self.spark, job.BROADCAST_OFF):
            plain = job.plan_summary(job.formatted_plan(job.labs_per_department(labs, encounters)))
            hinted = job.plan_summary(job.formatted_plan(
                job.labs_per_department(labs, encounters, broadcast=True)))
        self.assertEqual((plain["sort_merge_joins"], plain["broadcast_hash_joins"]), (1, 0))
        self.assertEqual((hinted["sort_merge_joins"], hinted["broadcast_hash_joins"]), (0, 1))
        self.assertLess(hinted["shuffle_exchanges"], plain["shuffle_exchanges"])

    def test_spark_conf_restores_the_previous_value(self):
        self.spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "1234")
        with job.spark_conf(self.spark, job.BROADCAST_OFF):
            self.assertEqual(self.spark.conf.get("spark.sql.autoBroadcastJoinThreshold"), "-1")
        self.assertEqual(self.spark.conf.get("spark.sql.autoBroadcastJoinThreshold"), "1234")
        self.spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

    def test_every_join_order_gives_the_same_totals(self):
        labs, vitals, encounters = self.frames()
        # ICU pairs: e1 2x3 = 6 (abnormal 1x3 = 3, heart rate 2 x 270 = 540) + e2 1x1 (abnormal 1, no rate).
        expected = [dict(pairs=7, abnormal_pairs=4, heart_rate_sum=540)]
        first_rows = {}
        for name, build in job.ORDER_VARIANTS.items():
            first, totals = build(labs, vitals, encounters, "ICU")
            self.assertEqual(job.normalise(totals.collect()), expected, name)
            first_rows[name] = first.count()
        # late: every lab x vital pair of all encounters (6 + 1 + 2); early: ICU labs; pre-aggregated: ICU encounters.
        self.assertEqual(first_rows, dict(late_filter=9, early_filter=3, pre_aggregated=2))

    def test_busiest_department(self):
        self.assertEqual(job.busiest_department(self.tables["encounters"]), "ICU")
        empty = self.tables["encounters"].where("department is null")
        with self.assertRaisesRegex(RuntimeError, "no encounter has a department"):
            job.busiest_department(empty)

    def test_run_reports_and_writes_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = job.run(self.spark, self.tables, repeats=1, output_dir=tmp)
            files = sorted(path.name for path in Path(tmp).iterdir())
            saved = json.loads((Path(tmp)/"join-strategies.json").read_text())
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(report["department"], "ICU")
        self.assertEqual(report["rows"], dict(encounters=4, lab_results=6, vitals=6))
        self.assertEqual(set(report["broadcast"]), {"automatic", "sort_merge", "broadcast"})
        self.assertEqual(report["join_order"]["early_filter"]["first_join_rows"], 3)
        self.assertIn("join-strategies.json", files)
        self.assertIn("join-broadcast-sort_merge-plan.txt", files)
        self.assertIn("join-order-pre_aggregated-plan.txt", files)
        self.assertEqual(saved["department"], "ICU")
        # Session settings are left as they were.
        self.assertNotEqual(self.spark.conf.get("spark.sql.autoBroadcastJoinThreshold", None), "-1")

    def test_load_tables_reads_generator_parquet_and_repairs_departments(self):
        raw = self.spark.createDataFrame([("e1", "ICU"), ("e5", "Emergency Department"), ("e6", "Cardio")],
                                         "encounter_id string, department string")
        with tempfile.TemporaryDirectory() as tmp:
            for name, frame in dict(self.tables, encounters=raw).items():
                frame.write.parquet(str(Path(tmp)/f"{name}.parquet"))
            loaded = job.load_tables(self.spark, tmp)
            self.assertEqual({name: frame.count() for name, frame in loaded.items()},
                             dict(encounters=3, lab_results=6, vitals=6))
            departments = {row["encounter_id"]: row["department"] for row in loaded["encounters"].collect()}
        self.assertEqual(departments, dict(e1="ICU", e5="EMERGENCY", e6="CARDIOLOGY"))

    def test_measure_builds_a_new_frame_for_each_run(self):
        labs, _, encounters = self.frames()
        built = []

        def build():
            built.append(1)
            return job.labs_per_department(labs, encounters)

        result, plan = job.measure(build, 2)
        self.assertEqual(len(built), 4)                 # plan + warm-up + 2 timed runs
        self.assertEqual(len(result["seconds"]), 2)
        self.assertEqual(result["best_seconds"], min(result["seconds"]))
        self.assertIn("Physical Plan", plan)


if __name__ == "__main__":
    unittest.main()
