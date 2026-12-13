"""check() of spark/batch/check_history.py on local Spark: a history copied faithfully passes, gaps fail."""
import datetime as dt
import importlib.util
import unittest

from spark.batch import check_history as job
from tests.unit.test_hospital_model import made_up

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
DAYS = 100          # more than SETTLED_DAYS, so the share of long stays is compared too


class Tables:
    """Stands in for the Iceberg catalog: check() only reads tables by name."""

    def __init__(self, frames):
        self.frames = frames

    def table(self, name):
        return self.frames[name]


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class CheckHistoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("check-history-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.templates = made_up()          # a year of templates; the check covers the first DAYS days
        cls.first = cls.templates.first_day
        cls.last = cls.first + dt.timedelta(days=DAYS - 1)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def silver_rows(self, skip=lambda day, person: False):
        rows = []
        for offset in range(DAYS):
            day = self.first + dt.timedelta(days=offset)
            # 10:00 in the hospital (UTC+7) is 03:00 UTC on the same day.
            admitted = dt.datetime(day.year, day.month, day.day, 3, tzinfo=dt.timezone.utc)
            for n, person in enumerate(self.templates.of_day(day)):
                if skip(day, person):
                    continue
                kind = "icu" if person.department == "ICU" else "inpatient"
                rows.append((f"{day}-{n}", kind, person.department, admitted, float(person.stay_days * 24), "batch"))
        # Neither stream rows nor outpatient visits belong to the copied history.
        rows.append(("s-1", "inpatient", "ICU", admitted, 10.0, "stream"))
        rows.append(("o-1", "outpatient", "SURGERY", admitted, 1.0, "batch"))
        return rows

    def tables(self, silver_rows, gold_days=None):
        silver = self.spark.createDataFrame(silver_rows, "encounter_id string, encounter_type string, "
                                            "department string, admission_time timestamp, "
                                            "length_of_stay_hours double, _source string")
        days = gold_days if gold_days is not None else [self.first + dt.timedelta(days=n) for n in range(DAYS)]
        gold = self.spark.createDataFrame([(day, "ICU", 0.5 + (n % 3) / 10) for n, day in enumerate(days)],
                                          "date date, department string, bed_utilization double")
        quarantine = self.spark.createDataFrame([("encounters", ["INVALID_DISCHARGE", "DUPLICATE"]),
                                                 ("encounters", ["DUPLICATE"])],
                                                "entity string, reason_codes array<string>")
        return Tables({"iceberg.silver.encounters": silver, "iceberg.gold.department_daily_metrics": gold,
                       "iceberg.silver.quarantine": quarantine})

    def test_a_faithful_history_passes(self):
        report = job.check(self.tables(self.silver_rows()), self.templates, self.first, self.last, 0.05)
        self.assertEqual(report["status"], "PASS", report["problems"])
        self.assertEqual(report["admissions"], report["expected_admissions"])
        self.assertEqual(report["gold_days"], DAYS)
        self.assertEqual(report["visits"], {"inpatient": report["admissions"] - report["visits"]["icu"],
                                            "icu": report["visits"]["icu"], "outpatient": 1})
        self.assertEqual(report["quarantine"], {"encounters:DUPLICATE": 2, "encounters:INVALID_DISCHARGE": 1})
        self.assertEqual(set(report["bed_use"]), {"ICU"})

    def test_a_ward_missing_for_a_month_and_a_missing_gold_day_fail(self):
        month = f"{self.first:%Y-%m}"
        rows = self.silver_rows(skip=lambda day, person: f"{day:%Y-%m}" == month and person.department == "CARDIOLOGY")
        missing = self.first + dt.timedelta(days=5)
        gold_days = [self.first + dt.timedelta(days=n) for n in range(DAYS) if n != 5]
        report = job.check(self.tables(rows, gold_days), self.templates, self.first, self.last, 0.05)
        self.assertEqual(report["status"], "FAIL")
        checks = {(problem["check"], problem["key"]) for problem in report["problems"]}
        self.assertIn(("admissions per month and ward", f"{month}|CARDIOLOGY"), checks)
        self.assertIn(("day without a Gold row", str(missing)), checks)

    def test_long_stays_shorter_than_recorded_fail_the_share_check(self):
        rows = [row[:4] + (min(row[4], 72.0),) + row[5:] for row in self.silver_rows()]
        report = job.check(self.tables(rows), self.templates, self.first, self.last, 0.05)
        self.assertIn("share of stays over 3 days", {problem["check"] for problem in report["problems"]})


if __name__ == "__main__":
    unittest.main()
