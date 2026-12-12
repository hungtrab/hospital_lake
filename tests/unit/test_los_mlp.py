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

    def silver(self, visits=3000):
        """Made-up admissions whose stay depends on the diagnosis only."""
        rng = random.Random(7)
        encounters, patients = [], []
        for n in range(visits):
            kind = rng.choice(["inpatient", "icu", "emergency", "outpatient"])
            department = {"emergency": "EMERGENCY", "icu": "ICU"}.get(kind, rng.choice(["CARDIOLOGY", "SURGERY"]))
            code = rng.choice(["I21", "K35", "J18", "S72"])
            hours = rng.uniform(90, 300) if code in ("I21", "S72") and rng.random() < 0.9 else rng.uniform(20, 70)
            if kind in ("emergency", "outpatient"):
                hours = rng.uniform(1, 12)
            admitted = datetime(2025, 1, 1) + timedelta(hours=rng.uniform(0, 8000))
            encounters.append((f"E{n}", f"P{n % 150}", kind, department, ts(admitted),
                               ts(admitted + timedelta(hours=hours)), code, rng.random() < 0.5))
        for p in range(150):
            patients.append((f"P{p}", rng.choice(["M", "F"]), 1940 + p % 60))
        # Still admitted at the cutoff: 100 h so far is a known long stay, 10 h is not known yet.
        encounters.append(("OPEN-LONG", "P1", "inpatient", "SURGERY", ts(AS_OF - timedelta(hours=100)), None, None, None))
        encounters.append(("OPEN-SHORT", "P1", "inpatient", "SURGERY", ts(AS_OF - timedelta(hours=10)), None, "K35", True))
        encounters.append(("LATE-DISCHARGE", "P2", "icu", "ICU", ts(AS_OF - timedelta(hours=10)),
                           ts(AS_OF + timedelta(hours=200)), "K35", True))
        frame = self.spark.createDataFrame
        return (frame(encounters, "encounter_id string, patient_id string, encounter_type string, department string, "
                                  "admission_time timestamp, discharge_time timestamp, diagnosis_code string, "
                                  "urgent boolean"),
                frame(patients, "patient_id string, gender string, birth_year int"))

    def test_labels_cover_admissions_only_and_skip_unknown_open_stays(self):
        from spark.ml.los_mlp import labelled_visits

        encounters, patients = self.silver()
        rows = {row.encounter_id: row for row in labelled_visits(encounters, patients, as_of=AS_OF).collect()}
        self.assertEqual(rows["OPEN-LONG"].label, 1.0)
        self.assertNotIn("OPEN-SHORT", rows)        # 10 h so far: label unknown
        self.assertNotIn("LATE-DISCHARGE", rows)    # discharged after the cutoff: not known at the cutoff
        # A visit to the emergency room that goes home is never long: keeping it would flatter the score.
        self.assertEqual({row.encounter_type for row in rows.values()}, {"inpatient", "icu"})
        self.assertEqual((rows["OPEN-LONG"].diagnosis_group, rows["OPEN-LONG"].urgency), ("unknown", "unknown"))
        source = {row.encounter_id: row for row in encounters.collect()}
        for encounter_id, row in rows.items():
            if encounter_id.startswith("E"):
                before = source[encounter_id]
                stay = before.discharge_time - before.admission_time
                self.assertEqual(row.label, float(stay.total_seconds() > 72 * 3600))
                self.assertEqual(row.urgency, "urgent" if before.urgent else "planned")

    def test_tables_without_the_new_columns_still_work(self):
        from spark.ml.los_mlp import labelled_visits

        encounters, patients = self.silver(50)
        rows = labelled_visits(encounters.drop("diagnosis_code", "urgent"), patients, as_of=AS_OF).collect()
        self.assertEqual({(row.diagnosis_code, row.diagnosis_group, row.urgency) for row in rows},
                         {(None, "unknown", "unknown")})

    def test_a_replayed_day_stays_on_one_side_of_the_split(self):
        from spark.ml.los_mlp import labelled_visits, sample_and_split

        start = datetime(2025, 3, 10, 20, tzinfo=timezone.utc)     # 11 March in hospital time
        rows = [(f"E{year}-{day}-{n}", "P1", "inpatient", "SURGERY", start + timedelta(days=364 * year + day, minutes=n),
                 start + timedelta(days=364 * year + day + 2)) for year in (0, 1) for day in range(60) for n in range(3)]
        encounters = self.spark.createDataFrame(rows, "encounter_id string, patient_id string, encounter_type string, "
                                                      "department string, admission_time timestamp, discharge_time timestamp")
        patients = self.spark.createDataFrame([("P1", "M", 1950)], "patient_id string, gender string, birth_year int")
        split, _ = sample_and_split(labelled_visits(encounters, patients, as_of=AS_OF), seed=1, test_fraction=0.3,
                                    max_rows=10_000)
        sides = {}
        for row in split.collect():
            sides.setdefault(row.encounter_id.split("-")[1], set()).add(row.split)
        self.assertEqual(len(sides), 60)
        self.assertTrue(all(len(side) == 1 for side in sides.values()))
        self.assertEqual({next(iter(side)) for side in sides.values()}, {"train", "test"})

    def test_network_learns_from_the_diagnosis_and_the_exported_scorer_matches_spark(self):
        from spark.ml.los_mlp import (CATEGORICAL, NUMERIC, baseline_rates, check_export, classification_metrics,
                                      diagnosis_rates, export_spec, labelled_visits, sample_and_split, train,
                                      with_diagnosis_rate)

        encounters, patients = self.silver()
        visits, total = sample_and_split(labelled_visits(encounters, patients, as_of=AS_OF),
                                         seed=42, test_fraction=0.25, max_rows=10_000)
        rates = diagnosis_rates(visits.where("split = 'train'"))
        self.assertGreater(rates["codes"]["I21"], 0.7)
        self.assertLess(rates["codes"]["K35"], 0.1)
        frame = with_diagnosis_rate(visits, rates).cache()
        self.assertEqual(frame.count(), total)     # max_rows above the total keeps every visit

        features, network, layers, scored = train(frame, seed=42, max_iter=60)
        self.assertEqual(layers[1:], [16, 8, 2])
        self.assertGreater(classification_metrics(scored, "mlp_probability")["auc"], 0.85)
        model = {"features": export_spec(features), "diagnosis_rates": rates,
                 "network": {"layers": layers, "weights": list(network.weights.toArray())},
                 "baseline": baseline_rates(frame.where("split = 'train'"))}
        parity = check_export(model, scored)
        self.assertLess(parity["probability_max_abs_diff"], 1e-6)
        visit = dict(encounter_type="inpatient", department="SURGERY", gender="F", age=60.0, urgent=True)
        high = mlp_export.predict(model, dict(visit, diagnosis_code="s72"))["probability"]
        self.assertGreater(high, mlp_export.predict(model, dict(visit, diagnosis_code="K35"))["probability"] + 0.4)
        # Unknown category values and missing facts are scored, not rejected.
        record = dict(encounter_type="icu", department="NEW_WARD", gender=None, age=None)
        result = mlp_export.predict(model, record)
        self.assertTrue(0.0 <= result["probability"] <= 1.0)
        self.assertEqual(result["baseline"], model["baseline"]["by_type"]["icu"])
        self.assertEqual(len(mlp_export.encode(model["features"], mlp_export.prepare(model, record))), layers[0])
        self.assertEqual(set(CATEGORICAL), {column["name"] for column in model["features"]["categorical"]})
        self.assertEqual(set(NUMERIC), {column["name"] for column in model["features"]["numeric"]})


class ExportTests(unittest.TestCase):
    def test_a_model_trained_before_the_diagnosis_is_scored_as_before(self):
        record = {"encounter_type": "icu", "diagnosis_code": "I21", "urgent": True}
        self.assertEqual(mlp_export.prepare({"features": {}}, record), record)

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
