"""Calendar spine, rolling windows, lag changes and readmissions in spark/analytics/admission_trends.py."""
import csv
import importlib.util
import json
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from spark.analytics import admission_trends as job

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
SCHEMA = ("encounter_id string, patient_id string, encounter_type string, department string, "
          "admission_time timestamp, discharge_time timestamp")


def utc(day, hour=3):
    """03:00 UTC is 10:00 in UTC+7, so the local date is the same day."""
    return datetime(2026, 11, day, hour, 0, tzinfo=timezone.utc)


class PureHelpers(unittest.TestCase):
    def rows(self):
        return [dict(department="ICU", admit_date=date(2026, 11, 1), admissions=2, running_total=2),
                dict(department="ICU", admit_date=date(2026, 11, 2), admissions=0, running_total=2),
                dict(department="ICU", admit_date=date(2026, 11, 3), admissions=1, running_total=3)]

    def test_check_series_accepts_a_consistent_series(self):
        self.assertEqual(job.check_series(self.rows(), 3), 3)

    def test_check_series_rejects_lost_admissions(self):
        with self.assertRaisesRegex(RuntimeError, "4 admitted, 3 in the series"):
            job.check_series(self.rows(), 4)

    def test_check_series_rejects_a_wrong_running_total(self):
        rows = self.rows()
        rows[-1]["running_total"] = 9
        with self.assertRaisesRegex(RuntimeError, r"\['ICU'\]"):
            job.check_series(rows, 3)

    def test_summarise_picks_busiest_day_and_peak_window(self):
        rows = [dict(department="ICU", admit_date=date(2026, 11, d), admissions=n, rolling_sum=r, load_rank=k)
                for d, n, r, k in [(1, 1, 1, 2), (2, 3, 4, 1), (3, 0, 4, 3)]]
        summary = job.summarise(rows, [dict(department="ICU", readmission_rate=0.25)])
        self.assertEqual(summary["ICU"], dict(days=3, admissions=4, peak_rolling_sum=4, peak_rolling_end="2026-11-02",
                                              busiest_day="2026-11-02", busiest_day_admissions=3,
                                              mean_per_day=1.333, readmission_rate=0.25))

    def test_args(self):
        self.assertEqual(job.parse_args([]).readmission_days, 30)
        with self.assertRaises(SystemExit):
            job.parse_args(["--readmission-days", "0"])


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class SparkTrends(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("admission-trends-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())
        rows = [
            # ICU: 2 admissions on 1 Nov, none on 2-7 Nov, 1 on 8 Nov.
            ("i1", "p1", "icu", "ICU", utc(1), utc(3)),
            ("i2", "p2", "icu", "ICU", utc(1), utc(2)),
            ("i3", "p1", "icu", "ICU", utc(8), utc(9)),       # p1 back 5 days after discharge: readmission
            # SURGERY: one admission on 2 Nov; 20:00 UTC on 1 Nov is 03:00 on 2 Nov local time.
            ("s1", "p3", "inpatient", "Surgery", utc(1, hour=20), utc(4)),
            ("o1", "p4", "outpatient", "ICU", utc(1), utc(1)),  # outpatient: not an admission
            ("n1", "p5", "icu", None, utc(1), None),            # no department: dropped
            ("p2b", "p2", "icu", "ICU", utc(2) + timedelta(days=60), None),  # 60 days later: not a readmission
        ]
        cls.encounters = cls.spark.createDataFrame(rows, SCHEMA)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_admissions_keep_bed_visits_and_use_the_local_date(self):
        admitted = job.admissions(self.encounters, repair_departments=True)
        dates = {row["encounter_id"]: (row["department"], row["admit_date"]) for row in admitted.collect()}
        self.assertNotIn("o1", dates)
        self.assertNotIn("n1", dates)
        self.assertEqual(dates["s1"], ("SURGERY", date(2026, 11, 2)))

    def test_calendar_fills_missing_days_with_zero(self):
        admitted = job.admissions(self.encounters, repair_departments=True).where("admit_date < '2026-12-01'")
        filled = job.fill_calendar(job.daily_counts(admitted))
        icu = {row["admit_date"].day: row["admissions"] for row in filled.where("department = 'ICU'").collect()}
        self.assertEqual(sorted(icu), list(range(1, 9)))              # 1..8 Nov, every day present
        self.assertEqual((icu[1], icu[4], icu[8]), (2, 0, 1))
        self.assertEqual(filled.where("department = 'SURGERY'").count(), 8)  # same calendar for every department

    def test_rolling_and_lag_columns(self):
        admitted = job.admissions(self.encounters, repair_departments=True).where("admit_date < '2026-12-01'")
        trends = job.with_trends(job.fill_calendar(job.daily_counts(admitted)))
        icu = {row["admit_date"].day: row for row in trends.where("department = 'ICU'").collect()}
        self.assertEqual(icu[7]["rolling_sum"], 2)        # 1..7 Nov
        self.assertEqual(icu[8]["rolling_sum"], 1)        # 2..8 Nov: 1 Nov has left the window
        self.assertEqual(icu[3]["rolling_mean"], 0.667)   # only 3 days so far
        self.assertIsNone(icu[1]["day_change"])
        self.assertEqual(icu[2]["day_change"], -2)
        self.assertIsNone(icu[7]["week_change"])
        self.assertEqual(icu[8]["week_change"], -1)       # 1 on 8 Nov vs 2 on 1 Nov
        self.assertEqual(icu[8]["running_total"], 3)
        self.assertEqual(icu[1]["load_rank"], 1)

    def test_readmissions_within_the_window(self):
        admitted = job.admissions(self.encounters, repair_departments=True)
        rows = {row["department"]: row.asDict() for row in job.readmissions(admitted, 30).collect()}
        self.assertEqual(rows["ICU"], dict(department="ICU", admissions=4, readmissions=1, readmission_rate=0.25))
        self.assertEqual(rows["SURGERY"]["readmissions"], 0)
        wider = {row["department"]: row["readmissions"] for row in job.readmissions(admitted, 90).collect()}
        self.assertEqual(wider["ICU"], 2)                 # p2's return after 60 days now counts

    def test_run_checks_and_writes_report_and_csv(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = job.run(self.spark, self.encounters, repair_departments=True, output_dir=tmp)
            saved = json.loads((Path(tmp)/"admission-trends.json").read_text())
            with (Path(tmp)/"admission-trends-daily.csv").open() as handle:
                daily = list(csv.DictReader(handle))
        self.assertEqual((report["status"], report["admissions"], report["departments"]), ("PASS", 5, 2))
        self.assertEqual(report["readmissions"], 1)
        self.assertEqual(report["per_department"]["ICU"]["busiest_day"], "2026-11-01")
        self.assertEqual(saved["calendar_days"], report["calendar_days"])
        self.assertEqual(len(daily), 2 * report["calendar_days"])
        self.assertEqual(tuple(daily[0]), job.TREND_COLUMNS)

    def test_run_fails_without_admissions(self):
        outpatients = self.encounters.where("encounter_type = 'outpatient'")
        with self.assertRaisesRegex(RuntimeError, "no bed-occupying admission"):
            job.run(self.spark, outpatients)


if __name__ == "__main__":
    unittest.main()
