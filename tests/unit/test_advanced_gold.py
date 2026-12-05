"""Pivot/unpivot and the pandas UDAF in spark/analytics/advanced_gold.py on local Spark."""
import importlib.util
import unittest
from datetime import datetime, timezone

from spark.analytics import advanced_gold as job
from spark.analytics.bucketing_experiment import shuffle_exchanges

HAS_SPARK_PANDAS = bool(importlib.util.find_spec("pyspark") and importlib.util.find_spec("pandas")
                        and importlib.util.find_spec("pyarrow"))


def utc(hour, day=1):
    return datetime(2026, 11, day, hour, 15, tzinfo=timezone.utc)


class PureHelpers(unittest.TestCase):
    def test_percentile_gap_check(self):
        big = dict(discharged_encounters=500, p90_los_hours=100.0)
        self.assertEqual(job.check_percentiles([dict(big, p90_los_hours_approx=101.0)], 0.05), 0.01)
        with self.assertRaises(RuntimeError):
            job.check_percentiles([dict(big, p90_los_hours_approx=120.0)], 0.05)
        small = dict(discharged_encounters=4, p90_los_hours=4.7, p90_los_hours_approx=5.0)
        self.assertEqual(job.check_percentiles([small], 0.05), 0.0)   # below min_rows: not enforced
        self.assertEqual(job.checked_departments([small, dict(big, p90_los_hours_approx=101.0)]), 1)

    def test_exchange_counter_reads_formatted_plans(self):
        plan = ("(3) Exchange\nInput [2]: [encounter_id#69, is_abnormal#70]\n"
                "Arguments: hashpartitioning(encounter_id#69, 4), ENSURE_REQUIREMENTS, [plan_id=148]\n"
                "(7) Exchange\nArguments: hashpartitioning(encounter_id#78, 4), ENSURE_REQUIREMENTS, [plan_id=149]\n"
                "(12) Exchange\nArguments: SinglePartition, ENSURE_REQUIREMENTS, [plan_id=150]\n")
        self.assertEqual(shuffle_exchanges(plan), 2)

    def test_args(self):
        self.assertEqual(job.parse_args([]).tolerance, 0.05)
        with self.assertRaises(SystemExit):
            job.parse_args(["--tolerance", "2"])


@unittest.skipUnless(HAS_SPARK_PANDAS, "pyspark, pandas and pyarrow are required")
class SparkAnalytics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("advanced-gold-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())
        rows = []
        # ED: admissions at 01:15 UTC (08:15 local) x3 and 17:15 UTC (00:15 local next day) x1.
        for i, hour in enumerate([1, 1, 1, 17]):
            rows.append((f"e{i}", "ED", utc(hour), "discharged", float(2 + i)))
        # ICU: 10 discharged stays 10..100 h at 03:15 UTC (10:15 local), one still admitted.
        for i in range(10):
            rows.append((f"i{i}", "ICU", utc(3, day=2), "discharged", float(10 * (i + 1))))
        rows.append(("i-open", "ICU", utc(3, day=3), "admitted", None))
        rows.append(("bad", None, utc(5), "discharged", 3.0))          # no department: excluded
        rows.append(("neg", "ED", utc(6), "discharged", -1.0))          # negative stay: not a percentile input
        cls.encounters = cls.spark.createDataFrame(
            rows, "encounter_id string, department string, admission_time timestamp, status string, "
                  "length_of_stay_hours double")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_pivot_uses_local_hours_and_round_trips(self):
        pivoted = job.department_hourly_pivot(self.encounters)
        rows = {r["department"]: r.asDict() for r in pivoted.collect()}
        self.assertEqual(set(rows), {"ED", "ICU"})
        self.assertEqual(rows["ED"]["h08"], 3)
        self.assertEqual(rows["ED"]["h00"], 1)            # 17:15 UTC is 00:15 in Hanoi
        self.assertEqual(rows["ED"]["h13"], 1)            # the negative-stay row is still an admission
        self.assertEqual(rows["ICU"]["h10"], 11)
        self.assertEqual(rows["ED"]["total"], 5)
        self.assertEqual(pivoted.columns, ["department", *job.HOUR_COLUMNS, "total"])
        self.assertEqual(job.check_pivot(pivoted, admitted_rows=16), 16)
        long = {(r["department"], r["hour"]): r["admissions"] for r in job.unpivot_hours(pivoted).collect()}
        self.assertEqual(len(long), 48)
        self.assertEqual(long[("ICU", 10)], 11)
        with self.assertRaises(RuntimeError):
            job.check_pivot(pivoted, admitted_rows=17)

    def test_udaf_matches_pandas_quantiles_and_approx(self):
        rows = {r["department"]: r.asDict() for r in job.los_percentiles(self.encounters).collect()}
        icu = rows["ICU"]
        self.assertEqual(icu["discharged_encounters"], 10)
        self.assertAlmostEqual(icu["p50_los_hours"], 55.0)      # pandas linear interpolation
        self.assertAlmostEqual(icu["p90_los_hours"], 91.0)
        self.assertEqual(icu["p90_los_hours_approx"], 90.0)     # nearest-rank approximation
        self.assertEqual(rows["ED"]["discharged_encounters"], 4)  # negative stay excluded
        self.assertAlmostEqual(rows["ED"]["p90_los_hours"], 4.7)
        self.assertEqual(job.check_percentiles(rows.values(), 0.05, min_rows=10), 0.010989)  # ICU only
        with self.assertRaises(RuntimeError):  # ED's 4 stays: 4.7 vs 5.0 is one value gap
            job.check_percentiles(rows.values(), 0.05, min_rows=1)
