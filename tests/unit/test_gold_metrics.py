"""Known-value tests for the historical Gold metrics (no Iceberg service needed)."""

import importlib.util
import unittest
from datetime import datetime, timezone


def utc_hour(value):
    """PySpark collects timestamps as naive local-time datetimes; key them in UTC."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H")


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class GoldMetricTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("gold-metric-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fixture(self):
        from pyspark.sql.types import StringType, StructField, StructType, TimestampType

        def ts(value):
            return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)

        # UTC instants; the hospital day is UTC+7 (Asia/Ho_Chi_Minh).
        encounters = self.spark.createDataFrame([
            ("e1", "p1", "icu", "ICU", ts("2026-10-01T10:15:00"), ts("2026-10-01T12:30:00")),
            ("e2", "p2", "inpatient", "CARDIOLOGY", ts("2026-10-01T11:00:00"), ts("2026-10-02T01:00:00")),
            ("e3", "p1", "icu", "ICU", ts("2026-10-02T02:00:00"), None),
            # Outpatient: no bed, not an admission; counted as an outpatient visit.
            ("e4", "p3", "outpatient", "CARDIOLOGY", ts("2026-10-01T03:00:00"), ts("2026-10-01T04:00:00")),
            # 20:00 UTC on 1 Oct is 03:00 on 2 Oct in Hanoi.
            ("e5", "p4", "inpatient", "CARDIOLOGY", ts("2026-10-01T20:00:00"), ts("2026-10-01T21:00:00")),
        ], StructType([
            StructField("encounter_id", StringType()),
            StructField("patient_id", StringType()),
            StructField("encounter_type", StringType()),
            StructField("department", StringType()),
            StructField("admission_time", TimestampType()),
            StructField("discharge_time", TimestampType()),
        ]))
        labs = self.spark.createDataFrame([
            ("l1", "Glucose", True, ts("2026-10-01T10:30:00")),
            ("l2", "Glucose", False, ts("2026-10-01T11:10:00")),
            ("l3", "Glucose", True, ts("2026-10-02T02:05:00")),
            ("l4", "Glucose", False, ts("2026-10-01T18:00:00")),
        ], ["lab_result_id", "test_name", "is_abnormal", "measured_at"])
        beds = self.spark.createDataFrame([
            ("b1", "transferred", ts("2026-10-01T11:20:00")),
        ], ["event_id", "event_type", "event_time"])
        return encounters, labs, beds

    # Midnight at the start of 3 Oct in Hanoi: 1 and 2 Oct are complete days.
    AS_OF = "2026-10-02T17:00:00Z"

    def test_hourly_and_icu_metrics(self):
        from spark.batch.silver_to_gold import build_gold

        result = build_gold(self.spark, *self.fixture(), as_of=self.AS_OF,
                            capacities={"ICU": 2, "CARDIOLOGY": 2})
        rows = {utc_hour(row.hour): row
                for row in result["hospital_hourly_metrics"].collect()}
        # The outpatient visit at 03:00 is neither an admission nor in the census.
        self.assertNotIn("2026-10-01 03", rows)
        self.assertEqual(sum(row.admissions for row in rows.values()), 4)
        self.assertEqual((rows["2026-10-01 10"].current_patients,
                          rows["2026-10-01 10"].admissions,
                          rows["2026-10-01 10"].active_icu_patients,
                          rows["2026-10-01 10"].abnormal_lab_results), (1, 1, 1, 1))
        self.assertEqual((rows["2026-10-01 11"].current_patients,
                          rows["2026-10-01 11"].transfers), (2, 1))
        self.assertEqual((rows["2026-10-01 12"].current_patients,
                          rows["2026-10-01 12"].discharges), (1, 1))
        self.assertEqual(rows["2026-10-01 20"].current_patients, 2)
        self.assertEqual(rows["2026-10-02 01"].current_patients, 0)
        self.assertEqual(rows["2026-10-02 04"].current_patients, 1)
        icu = {utc_hour(row.timestamp): row
               for row in result["icu_occupancy"].collect()}
        self.assertEqual((icu["2026-10-01 10"].occupied_beds,
                          icu["2026-10-01 10"].total_beds,
                          icu["2026-10-01 10"].available_beds,
                          icu["2026-10-01 10"].occupancy_rate), (1, 2, 1, 0.5))
        self.assertEqual(icu["2026-10-01 12"].occupied_beds, 0)

    def test_daily_metrics_use_hanoi_days_and_bed_visits(self):
        from spark.batch.silver_to_gold import build_gold

        result = build_gold(self.spark, *self.fixture(), as_of=self.AS_OF,
                            capacities={"ICU": 2, "CARDIOLOGY": 2})
        dept = {(str(row.date), row.department): row
                for row in result["department_daily_metrics"].collect()}
        # Only complete Hanoi days before the cutoff.
        self.assertEqual({day for day, _ in dept}, {"2026-10-01", "2026-10-02"})
        icu_day = dept["2026-10-01", "ICU"]
        self.assertEqual((icu_day.admissions, icu_day.discharges, icu_day.unique_patients,
                          icu_day.outpatient_visits), (1, 1, 1, 0))
        self.assertAlmostEqual(icu_day.avg_length_of_stay_hours, 2.25)
        self.assertAlmostEqual(icu_day.bed_utilization, 2.25 / 48)
        # One discharge in the group: the sample standard deviation is undefined.
        self.assertIsNone(icu_day.stddev_length_of_stay_hours)
        cardio_1 = dept["2026-10-01", "CARDIOLOGY"]
        # e2 only: the outpatient visit e4 is not an admission, e5 belongs to 2 Oct in Hanoi.
        self.assertEqual((cardio_1.admissions, cardio_1.discharges, cardio_1.outpatient_visits), (1, 0, 1))
        self.assertAlmostEqual(cardio_1.bed_utilization, 6 / 48)   # e2 from 18:00 to midnight
        cardio_2 = dept["2026-10-02", "CARDIOLOGY"]
        self.assertEqual((cardio_2.admissions, cardio_2.discharges, cardio_2.unique_patients), (1, 2, 2))
        self.assertAlmostEqual(cardio_2.avg_length_of_stay_hours, 7.5)          # stays of 14 h and 1 h
        self.assertAlmostEqual(cardio_2.stddev_length_of_stay_hours, 84.5 ** 0.5)
        self.assertAlmostEqual(cardio_2.bed_utilization, 9 / 48)    # e2 until 08:00, e5 from 03:00 to 04:00
        self.assertAlmostEqual(dept["2026-10-02", "ICU"].bed_utilization, 15 / 48)  # e3 from 09:00, still admitted
        plan = result["department_daily_metrics"]._jdf.queryExecution().executedPlan().toString()
        self.assertIn("BroadcastHashJoin", plan)
        labs = {(str(row.date), row.test_name): row
                for row in result["lab_daily_metrics"].collect()}
        self.assertEqual((labs["2026-10-01", "Glucose"].total_tests,
                          labs["2026-10-01", "Glucose"].abnormal_tests,
                          labs["2026-10-01", "Glucose"].abnormal_rate), (2, 1, 0.5))
        self.assertEqual(labs["2026-10-02", "Glucose"].total_tests, 2)   # l4 is 01:00 on 2 Oct in Hanoi

    def test_fast_forward_leaves_the_daily_history_unchanged(self):
        from pyspark.sql import functions as F

        from spark.batch.silver_to_gold import build_gold

        encounters, labs, beds = self.fixture()
        capacities = {"ICU": 2, "CARDIOLOGY": 2}
        before = build_gold(self.spark, encounters, labs, beds, as_of=self.AS_OF, capacities=capacities)
        plain = (encounters.withColumn("length_of_stay_hours", (F.unix_timestamp("discharge_time")
                                                                - F.unix_timestamp("admission_time")) / 3600.0)
                 .withColumn("sim_speed", F.lit(1)))
        # e2 arrived at real speed; fast-forward then sent its discharge 13 hours early.
        early = plain.withColumn("discharge_time", F.when(F.col("encounter_id") == "e2", F.expr(
            "admission_time + INTERVAL 1 HOUR")).otherwise(F.col("discharge_time")))
        fast = early.where("encounter_id = 'e5'").withColumn("encounter_id", F.lit("fast")).withColumn(
            "sim_speed", F.lit(200)).unionByName(early)
        fast_labs = labs.withColumn("encounter_id", F.lit("e1")).unionByName(
            labs.withColumn("encounter_id", F.lit("fast")).withColumn("lab_result_id", F.concat(F.lit("f"), "lab_result_id")))
        after = build_gold(self.spark, fast, fast_labs, beds, as_of=self.AS_OF, capacities=capacities)
        for name in ("department_daily_metrics", "lab_daily_metrics", "hospital_hourly_metrics"):
            with self.subTest(name):
                self.assertEqual(sorted(map(str, after[name].collect())), sorted(map(str, before[name].collect())))

    def test_days_without_any_record_are_left_out(self):
        from spark.batch.silver_to_gold import build_gold

        encounters, labs, beds = self.fixture()
        later = self.spark.createDataFrame([
            ("e9", "p9", "icu", "ICU", datetime(2026, 10, 20, 3, tzinfo=timezone.utc),
             datetime(2026, 10, 21, 3, tzinfo=timezone.utc))], encounters.schema)
        result = build_gold(self.spark, encounters.unionByName(later), labs, beds,
                            as_of="2026-10-21T17:00:00Z", capacities={"ICU": 2, "CARDIOLOGY": 2})
        daily = {(str(r.date), r.department): r for r in result["department_daily_metrics"].collect()}
        self.assertEqual({day for day, _ in daily}, {"2026-10-01", "2026-10-02", "2026-10-20", "2026-10-21"})
        # e3 was never discharged before the records stop: it holds no bed after the gap.
        self.assertAlmostEqual(daily["2026-10-02", "ICU"].bed_utilization, 15 / 48)
        self.assertAlmostEqual(daily["2026-10-20", "ICU"].bed_utilization, 14 / 48)
        self.assertEqual(daily["2026-10-20", "ICU"].unique_patients, 1)
        hours = {utc_hour(r.hour): r for r in result["hospital_hourly_metrics"].collect()}
        self.assertEqual(hours["2026-10-02 16"].current_patients, 1)
        self.assertNotIn("2026-10-02 17", hours)   # 3 Oct in Hanoi
        self.assertNotIn("2026-10-10 00", hours)
        self.assertEqual((hours["2026-10-20 03"].current_patients,
                          hours["2026-10-20 03"].active_icu_patients), (1, 1))
        self.assertEqual(hours["2026-10-21 04"].current_patients, 0)
        self.assertEqual(sum(r.discharges for r in hours.values()), 4)
        self.assertNotIn("2026-10-10 00", {utc_hour(r.timestamp) for r in result["icu_occupancy"].collect()})

    def test_quiet_week_keeps_its_beds_and_a_stopped_source_ends_the_tables(self):
        from spark.batch.silver_to_gold import build_gold

        def icu(as_of):
            rows = build_gold(self.spark, *self.fixture(), as_of=as_of,
                              capacities={"ICU": 2, "CARDIOLOGY": 2})["department_daily_metrics"].collect()
            return {str(r.date): r.bed_utilization for r in rows if r.department == "ICU"}

        quiet = icu("2026-10-07T17:00:00Z")          # five days without a record: e3 is still in bed
        self.assertEqual(max(quiet), "2026-10-07")
        self.assertAlmostEqual(quiet["2026-10-05"], 24 / 48)
        self.assertEqual(max(icu("2026-10-30T17:00:00Z")), "2026-10-02")

    def test_invalid_capacity_and_duplicate_encounter_fail(self):
        from spark.batch.silver_to_gold import build_gold

        encounters, labs, beds = self.fixture()
        with self.assertRaisesRegex(ValueError, "capacity"):
            build_gold(self.spark, encounters, labs, beds,
                       as_of=self.AS_OF, capacities={"ICU": 2})
        duplicate = encounters.unionByName(encounters.limit(1))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            build_gold(self.spark, duplicate, labs, beds,
                       as_of=self.AS_OF,
                       capacities={"ICU": 2, "CARDIOLOGY": 2})



class CapacityTests(unittest.TestCase):
    def test_capacity_scales_with_patients(self):
        from spark.batch.silver_to_gold import parse_beds_per_1000, scaled_capacities

        ratios = parse_beds_per_1000("ICU=7.1,EMERGENCY=1.0,CARDIOLOGY=4.8")
        self.assertEqual(scaled_capacities(ratios, 1000), {"ICU": 7, "EMERGENCY": 1, "CARDIOLOGY": 5})
        self.assertEqual(scaled_capacities(ratios, 4_700_015)["ICU"], 33370)
        self.assertEqual(scaled_capacities(ratios, 10), {"ICU": 1, "EMERGENCY": 1, "CARDIOLOGY": 1})

    def test_bad_ratios_fail(self):
        from spark.batch.silver_to_gold import parse_beds_per_1000, scaled_capacities

        for value in ("CARDIOLOGY=4.8", "ICU=0", "ICU=-1", "ICU=abc", "icu=1", "ICU=1,ICU=2", "ICU=nan"):
            with self.assertRaises(ValueError, msg=value):
                parse_beds_per_1000(value)
        with self.assertRaises(ValueError):
            scaled_capacities({"ICU": 7.1}, 0)


if __name__ == "__main__":
    unittest.main()
