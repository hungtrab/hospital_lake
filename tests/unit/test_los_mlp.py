"""Long-stay MLP: labels, first measurements, and the exported scorer against Spark."""

import importlib.util
import random
import unittest
from datetime import datetime, timedelta, timezone

from spark.ml import mlp_export

AS_OF = datetime(2026, 9, 1)


def ts(value):
    return value.replace(tzinfo=timezone.utc)


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class LosMlpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[2]").appName("los-mlp-tests")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_classification_metrics_threshold_and_calibration(self):
        from spark.ml.los_mlp import classification_metrics
        rows = [(0.9, 1.0), (0.8, 1.0), (0.7, 0.0), (0.2, 1.0), (0.1, 0.0), (0.05, 0.0)]
        m = classification_metrics(self.spark.createDataFrame(rows, "score double, label double"), "score")
        self.assertAlmostEqual(m["precision"], 2 / 3)
        self.assertAlmostEqual(m["recall"], 2 / 3)
        self.assertAlmostEqual(m["f1"], 2 / 3)
        self.assertEqual(sum(b["visits"] for b in m["calibration"]), 6)
        top = next(b for b in m["calibration"] if b["bin"] == 9)
        self.assertEqual((top["visits"], top["observed"]), (1, 1.0))

    def silver(self, visits=400):
        rng = random.Random(7)
        encounters, patients, labs, vitals = [], [], [], []
        ranges = {"emergency": (2, 12), "inpatient": (24, 240), "icu": (24, 336), "outpatient": (0.5, 3)}
        for n in range(visits):
            kind = rng.choice(list(ranges))
            department = {"emergency": "EMERGENCY", "icu": "ICU"}.get(kind, rng.choice(["CARDIOLOGY", "SURGERY"]))
            admitted = datetime(2026, 1, 1) + timedelta(hours=rng.uniform(0, 5000))
            discharged = admitted + timedelta(hours=rng.uniform(*ranges[kind]))
            encounters.append((f"E{n}", f"P{n % 150}", kind, department, ts(admitted), ts(discharged)))
            for code, mean in (("GLU", 85.0), ("NA", 140.0), ("XYZ", 1.0)):
                for k in range(2):   # the first value must win
                    labs.append((f"L{n}-{code}-{k}", f"E{n}", code, mean + k * 100,
                                 ts(admitted + timedelta(minutes=30 * (k + 1)))))
            vitals.append((f"V{n}", f"E{n}", 80 + n % 20, 97.0, 120, 80, 37.0, ts(admitted + timedelta(hours=1))))
        for p in range(150):
            patients.append((f"P{p}", rng.choice(["MALE", "FEMALE"]), 1940 + p % 60))
        # Still admitted at the cutoff: 100 h so far is a known long stay, 10 h is not known yet.
        encounters.append(("OPEN-LONG", "P1", "inpatient", "SURGERY", ts(AS_OF - timedelta(hours=100)), None))
        encounters.append(("OPEN-SHORT", "P1", "inpatient", "SURGERY", ts(AS_OF - timedelta(hours=10)), None))
        encounters.append(("LATE-DISCHARGE", "P2", "icu", "ICU", ts(AS_OF - timedelta(hours=10)),
                           ts(AS_OF + timedelta(hours=200))))
        frame = self.spark.createDataFrame
        return (frame(encounters, "encounter_id string, patient_id string, encounter_type string, department string, "
                                  "admission_time timestamp, discharge_time timestamp"),
                frame(patients, "patient_id string, gender string, birth_year int"),
                frame(labs, "lab_result_id string, encounter_id string, test_code string, result_value double, "
                            "measured_at timestamp"),
                frame(vitals, "measurement_id string, encounter_id string, heart_rate int, spo2 double, "
                              "systolic_bp int, diastolic_bp int, temperature double, measured_at timestamp"))

    def test_labels_skip_outpatients_and_unknown_open_stays(self):
        from spark.ml.los_mlp import labelled_visits

        encounters, patients, _, _ = self.silver()
        rows = {row.encounter_id: row for row in labelled_visits(encounters, patients, as_of=AS_OF).collect()}
        self.assertEqual(rows["OPEN-LONG"].label, 1.0)
        self.assertNotIn("OPEN-SHORT", rows)        # 10 h so far: label unknown
        self.assertNotIn("LATE-DISCHARGE", rows)    # discharged after the cutoff: not known at the cutoff
        self.assertTrue(all(row.encounter_type != "outpatient" for row in rows.values()))
        source = {row.encounter_id: row for row in encounters.collect()}
        for encounter_id, row in rows.items():
            if encounter_id.startswith("E"):
                stay = source[encounter_id].discharge_time - source[encounter_id].admission_time
                self.assertEqual(row.label, float(stay.total_seconds() > 72 * 3600))

    def test_first_measurements_and_exported_scorer_match_spark(self):
        from pyspark.sql import functions as F

        from spark.ml.los_mlp import (CATEGORICAL, NUMERIC, baseline_rates, check_export, export_spec,
                                      labelled_visits, sample_and_split, train, with_first_measurements)

        encounters, patients, labs, vitals = self.silver()
        visits, total = sample_and_split(labelled_visits(encounters, patients, as_of=AS_OF),
                                         seed=42, test_fraction=0.25, max_rows=10_000)
        frame = with_first_measurements(visits, labs, vitals).cache()
        first = frame.where(F.col("encounter_id") == "E0").first()
        self.assertEqual((first.lab_GLU, first.lab_NA), (85.0, 140.0))
        self.assertIsNone(first.lab_HGB)           # never measured: imputed later
        self.assertEqual(frame.count(), total)     # max_rows above the total keeps every visit

        features, network, layers, scored = train(frame, seed=42, max_iter=30)
        self.assertEqual(layers[1:], [16, 8, 2])
        model = {"features": export_spec(features),
                 "network": {"layers": layers, "weights": list(network.weights.toArray())},
                 "baseline": baseline_rates(frame.where(F.col("split") == "train"))}
        parity = check_export(model, scored)
        self.assertLess(parity["probability_max_abs_diff"], 1e-6)
        # Unknown category values and missing numbers are scored, not rejected.
        record = {name: None for name in NUMERIC}
        record.update(encounter_type="icu", department="NEW_WARD", gender=None)
        result = mlp_export.predict(model, record)
        self.assertTrue(0.0 <= result["probability"] <= 1.0)
        self.assertEqual(result["baseline"], model["baseline"]["by_type"]["icu"])
        self.assertEqual(len(mlp_export.encode(model["features"], record)), layers[0])
        self.assertEqual(set(CATEGORICAL), {column["name"] for column in model["features"]["categorical"]})


class ExportTests(unittest.TestCase):
    def test_forward_pass_layout(self):
        # 2 inputs -> 1 hidden unit -> 2 outputs; column-major weights, then biases.
        network = {"layers": [2, 1, 2], "weights": [1.0, -1.0, 0.0, 2.0, -2.0, 0.5, -0.5]}
        hidden = 1 / (1 + 2.718281828459045 ** -(1.0 * 3 - 1.0 * 1))
        z1, z0 = -2.0 * hidden - 0.5, 2.0 * hidden + 0.5
        expected = 1 / (1 + 2.718281828459045 ** (z0 - z1))
        self.assertAlmostEqual(mlp_export.probability(network, [3.0, 1.0]), expected)
        with self.assertRaises(ValueError):
            mlp_export.probability(network, [1.0])


if __name__ == "__main__":
    unittest.main()
