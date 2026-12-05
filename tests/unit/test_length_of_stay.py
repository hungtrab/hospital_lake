"""Local Spark tests for the length-of-stay Spark ML pipeline (no Iceberg needed)."""

import importlib.util
import random
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from spark.ml import length_of_stay as los


HAS_SPARK_ML = bool(importlib.util.find_spec("pyspark") and importlib.util.find_spec("numpy"))
DEPARTMENT_HOURS = {"ICU": 120.0, "SURGERY": 72.0, "CARDIOLOGY": 48.0, "EMERGENCY": 8.0}
DEPARTMENT_TYPE = {"ICU": "icu", "EMERGENCY": "emergency", "SURGERY": "inpatient", "CARDIOLOGY": "inpatient"}
FAST = dict(tune=False, compare_forest=False)


class ArgumentTests(unittest.TestCase):
    def test_defaults_and_validation(self):
        args = los.parse_args([])
        self.assertEqual((args.catalog, args.seed, args.test_fraction), ("iceberg", 42, 0.2))
        for bad in (["--catalog", "iceberg; DROP"], ["--test-fraction", "1"],
                    ["--test-fraction", "0"], ["--max-iter", "0"], ["--reg-param", "-1"]):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                los.parse_args(bad)


@unittest.skipUnless(HAS_SPARK_ML, "pyspark and numpy are required for Spark ML")
class LengthOfStayPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("los-ml-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def to_frames(self, encounters, patients):
        from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                                       StructType, TimestampType)

        encounter_schema = StructType([
            StructField("encounter_id", StringType()), StructField("patient_id", StringType()),
            StructField("encounter_type", StringType()), StructField("department", StringType()),
            StructField("admission_time", TimestampType()), StructField("status", StringType()),
            StructField("length_of_stay_hours", DoubleType())])
        patient_schema = StructType([
            StructField("patient_id", StringType()), StructField("gender", StringType()),
            StructField("birth_year", IntegerType())])
        return (self.spark.createDataFrame(encounters, encounter_schema),
                self.spark.createDataFrame(patients, patient_schema))

    def frames(self, n=400, admitted=20):
        """Synthetic encounters whose stay depends on department, plus noise."""
        rng = random.Random(7)
        start = datetime(2026, 8, 1, tzinfo=timezone.utc)
        departments = list(DEPARTMENT_HOURS)
        encounters, patients = [], []
        for i in range(n + admitted):
            department = departments[i % len(departments)]
            admitted_at = start + timedelta(hours=rng.randrange(0, 24 * 30))
            open_stay = i >= n
            hours = None if open_stay else max(1.0, DEPARTMENT_HOURS[department] + rng.gauss(0, 6))
            encounters.append((f"E{i:05d}", f"P{i:05d}", DEPARTMENT_TYPE[department], department,
                               admitted_at, "admitted" if open_stay else "discharged", hours))
            # Silver stores gender upper case; every 25th patient lacks a birth year (Imputer).
            patients.append((f"P{i:05d}", "FEMALE" if i % 2 else "MALE",
                             None if i % 25 == 0 else 1940 + rng.randrange(0, 80)))
        return self.to_frames(encounters, patients)

    def split_frame(self, frames=None, **kwargs):
        encounters, patients = frames or self.frames(**kwargs)
        return los.assign_split(los.build_features(encounters, patients), seed=42, test_fraction=0.2)

    def test_features_use_admission_facts_and_label_only_discharged(self):
        rows = {r["encounter_id"]: r for r in self.split_frame().collect()}
        self.assertEqual(len(rows), 420)
        closed, still_open = rows["E00001"], rows["E00405"]
        self.assertIsNotNone(closed["label"])
        self.assertIn(closed["split"], ("train", "test"))
        self.assertIsNone(still_open["label"])
        self.assertEqual(still_open["split"], "admitted")
        self.assertIsNone(rows["E00000"]["age_at_admission"])  # missing birth year stays null
        self.assertEqual(rows["E00001"]["gender"], "FEMALE")

    def test_split_is_deterministic_and_close_to_fraction(self):
        first = {r["encounter_id"]: r["split"] for r in self.split_frame().collect()}
        second = {r["encounter_id"]: r["split"] for r in self.split_frame().repartition(3).collect()}
        self.assertEqual(first, second)
        test_share = sum(v == "test" for v in first.values()) / 400
        self.assertGreater(test_share, 0.12)
        self.assertLess(test_share, 0.28)

    def test_pipeline_trains_scores_every_row_and_beats_mean_baseline(self):
        model, scored, counts, metrics = los.train_and_evaluate(self.split_frame(), **FAST)
        self.assertEqual(sum(counts.values()), 420)
        self.assertEqual(counts["admitted"], 20)
        self.assertEqual([type(s).__name__ for s in model.stages],
                         ["ImputerModel", "StringIndexerModel", "OneHotEncoderModel",
                          "VectorAssembler", "LinearRegressionModel"])
        predictions = [r["prediction"] for r in scored.select("prediction").collect()]
        self.assertEqual(len(predictions), 420)
        self.assertTrue(all(p is not None and p >= 0 for p in predictions))
        self.assertLess(metrics["rmse"], metrics["baseline_rmse"] / 2)
        self.assertGreater(metrics["r2"], 0.8)

        output = los.prediction_rows(scored, run_id="run1")
        self.assertEqual(output.columns, ["encounter_id", "department", "encounter_type",
                                          "admission_time", "split", "actual_length_of_stay_hours",
                                          "predicted_length_of_stay_hours", "model_run_id", "trained_at"])

    def test_model_is_fitted_on_train_rows_only(self):
        for options in (FAST, dict(tune=True, compare_forest=False)):
            with self.subTest(options=options):
                model, _, counts, _ = los.train_and_evaluate(self.split_frame(), **options)
                self.assertEqual(model.stages[-1].summary.numInstances, counts["train"])

    def test_negative_extrapolation_is_clipped_to_zero(self):
        """Stay falls with age; a very old admitted patient extrapolates below zero."""
        start = datetime(2026, 8, 1, 10, tzinfo=timezone.utc)
        encounters, patients = [], []
        for i in range(120):
            age = 20 + i % 60
            encounters.append((f"E{i:05d}", f"P{i:05d}", "inpatient", "SURGERY", start,
                               "discharged", 300.0 - 3.0 * age))
            patients.append((f"P{i:05d}", "MALE", 2026 - age))
        encounters.append(("E-OLD", "P-OLD", "inpatient", "SURGERY", start, "admitted", None))
        patients.append(("P-OLD", "MALE", 2026 - 400))
        frame = self.split_frame(self.to_frames(encounters, patients))
        _, scored, _, _ = los.train_and_evaluate(frame, min_train_rows=20, **FAST)
        old = scored.where("encounter_id = 'E-OLD'").first()
        self.assertEqual(old["prediction"], 0.0)

    def test_tuning_forest_and_reference_metrics_are_reported(self):
        model, _, _, metrics = los.train_and_evaluate(self.split_frame())
        self.assertEqual(metrics["grid_size"], 6)
        self.assertIn(metrics["best_reg_param"], (0.0, 0.1, 1.0))
        self.assertIn(metrics["best_elastic_net_param"], (0.0, 0.5))
        self.assertEqual(model.stages[-1].getRegParam(), metrics["best_reg_param"])
        for key in ("random_forest_rmse", "random_forest_r2",
                    "encounter_type_mean_rmse", "encounter_type_mean_r2"):
            self.assertIsInstance(metrics[key], float)
        # Two inpatient departments differ, so department features beat per-type means here.
        self.assertGreater(metrics["r2"], metrics["encounter_type_mean_r2"])

    def test_unseen_category_is_scored_not_rejected(self):
        from pyspark.sql import functions as F

        frame = self.split_frame()
        model, _, _, _ = los.train_and_evaluate(frame, **FAST)
        unseen = frame.limit(3).withColumn("department", F.lit("PEDIATRICS"))
        self.assertEqual(model.transform(unseen).where(F.col("prediction").isNotNull()).count(), 3)

    def test_saved_model_reloads_with_identical_predictions(self):
        frame = self.split_frame()
        model, scored, _, _ = los.train_and_evaluate(frame, **FAST)
        with tempfile.TemporaryDirectory() as directory:
            path = f"{directory}/los-model"
            model.write().overwrite().save(path)
            los.verify_reload(path, frame, scored)

    def test_too_little_training_data_fails_clearly(self):
        with self.assertRaisesRegex(RuntimeError, "at least 50 discharged"):
            los.train_and_evaluate(self.split_frame(n=30, admitted=0), **FAST)


if __name__ == "__main__":
    unittest.main()
