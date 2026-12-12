"""Long-stay MLP and the stream part of Silver: sampling and stream-only metrics."""

import importlib.util
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

AS_OF = datetime(2026, 12, 12)
ROOT = Path(__file__).resolve().parents[2]


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class LosMlpStreamTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("los-mlp-stream-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def encounters(self, with_source=True):
        start = datetime(2026, 11, 1, tzinfo=timezone.utc)
        rows = [(f"E{i}", "P1", "inpatient", "SURGERY", start, start + timedelta(hours=10 + i), "batch")
                for i in range(2000)]
        rows += [(f"E-V{i}", "P-V1", "inpatient", "CARDIOLOGY", start, start + timedelta(hours=40 * i),
                  "stream") for i in range(1, 6)]
        schema = ("encounter_id string, patient_id string, encounter_type string, department string, "
                  "admission_time timestamp, discharge_time timestamp, _source string")
        frame = self.spark.createDataFrame(rows, schema)
        return frame if with_source else frame.drop("_source")

    def patients(self):
        return self.spark.createDataFrame([("P1", "M", 1950), ("P-V1", None, 1960)],
                                          "patient_id string, gender string, birth_year int")

    def test_labelled_visits_carry_the_source(self):
        from spark.ml.los_mlp import labelled_visits

        rows = labelled_visits(self.encounters(), self.patients(), as_of=AS_OF).collect()
        self.assertEqual({row._source for row in rows}, {"batch", "stream"})
        old = labelled_visits(self.encounters(with_source=False), self.patients(), as_of=AS_OF).collect()
        self.assertEqual({row._source for row in old}, {"batch"})

    def test_labels_use_the_simulated_stay(self):
        from spark.ml.los_mlp import labelled_visits

        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        hour = timedelta(hours=1)
        rows = [("LONG", start, start + hour, 100.0, 200, start + timedelta(days=90)),     # 100 h in half an hour
                ("PAUSED", start, start + 200 * hour, 20.0, 1, start),                     # a pause made it look long
                ("OPEN-FAST", start, None, None, 200, start), ("OPEN", start, None, None, 1, start)]
        frame = self.spark.createDataFrame(
            [(key, "P1", "inpatient", "SURGERY", a, d, los, speed, sim, "stream") for key, a, d, los, speed, sim in rows],
            "encounter_id string, patient_id string, encounter_type string, department string, admission_time timestamp, "
            "discharge_time timestamp, length_of_stay_hours double, sim_speed int, sim_admission_time timestamp, _source string")
        labels = {row.encounter_id: row for row in labelled_visits(frame, self.patients(), as_of=AS_OF).collect()}
        self.assertEqual({key: row.label for key, row in labels.items()}, {"LONG": 1.0, "PAUSED": 0.0, "OPEN": 1.0})
        self.assertNotEqual(labels["LONG"].cycle_day, labels["OPEN"].cycle_day)             # split by the copied day

    def test_stream_visits_always_sampled(self):
        from pyspark.sql import functions as F

        from spark.ml.los_mlp import labelled_visits, sample_and_split

        visits = labelled_visits(self.encounters(), self.patients(), as_of=AS_OF)
        sampled, total = sample_and_split(visits, seed=42, test_fraction=0.2, max_rows=100,
                                          always_include=F.col("_source") == "stream")
        self.assertEqual(total, 2005)
        ids = {row.encounter_id for row in sampled.collect()}
        self.assertTrue({f"E-V{i}" for i in range(1, 6)} <= ids)
        self.assertLess(len(ids), 400)

    def scored(self, rows):
        return self.spark.createDataFrame(
            rows, "split string, _source string, label double, mlp_probability double, baseline_probability double")

    def test_stream_metrics_null_without_stream_test_rows(self):
        from spark.ml.los_mlp import stream_metrics

        result = stream_metrics(self.scored([("test", "batch", 1.0, 0.9, 0.8), ("train", "stream", 0.0, 0.1, 0.2)]))
        self.assertEqual(result, dict(stream_test_rows=0, stream_mlp_auc=None, stream_mlp_brier=None,
                                      stream_baseline_auc=None))

    def test_stream_metrics_single_class_has_no_auc(self):
        from spark.ml.los_mlp import stream_metrics

        result = stream_metrics(self.scored([("test", "stream", 1.0, 0.9, 0.8), ("test", "stream", 1.0, 0.7, 0.8)]))
        self.assertEqual(result["stream_test_rows"], 2)
        self.assertIsNone(result["stream_mlp_auc"])
        self.assertAlmostEqual(result["stream_mlp_brier"], (0.01 + 0.09) / 2)

    def test_stream_metrics_present(self):
        from spark.ml.los_mlp import stream_metrics

        result = stream_metrics(self.scored([
            ("test", "stream", 1.0, 0.9, 0.5), ("test", "stream", 0.0, 0.2, 0.5), ("test", "stream", 1.0, 0.6, 0.5),
            ("test", "batch", 0.0, 0.99, 0.1), ("train", "stream", 0.0, 0.99, 0.5)]))
        self.assertEqual(result["stream_test_rows"], 3)
        self.assertAlmostEqual(result["stream_mlp_auc"], 1.0)
        self.assertAlmostEqual(result["stream_baseline_auc"], 0.5)

    def test_model_table_ddl_has_stream_columns(self):
        from spark.ml.los_mlp import STREAM_METRIC_COLUMNS

        ddl = (ROOT / "sql" / "iceberg" / "create_ml_tables.sql").read_text(encoding="utf-8")
        table = re.search(r"iceberg\.gold\.los_risk_model \((.*?)\) USING", ddl, re.S).group(1)
        for name, kind in STREAM_METRIC_COLUMNS.items():
            self.assertRegex(table, rf"\b{name} {kind}\b")


class GoldRunTests(unittest.TestCase):
    def test_gold_parse_args_does_not_need_a_session(self):
        from spark.batch.silver_to_gold import parse_args

        args = parse_args(["--as-of", "2026-12-12T00:00:00Z", "--bed-capacities",
                           "EMERGENCY=1,ICU=1,CARDIOLOGY=1,INTERNAL_MEDICINE=1,SURGERY=1"])
        self.assertEqual(args.as_of, "2026-12-12T00:00:00Z")
        self.assertEqual(args.fixed["ICU"], 1)


if __name__ == "__main__":
    unittest.main()
