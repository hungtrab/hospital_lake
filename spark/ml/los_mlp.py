"""Long-stay risk with a multilayer perceptron (Spark MLlib MultilayerPerceptronClassifier).

Question: will an admission last more than 72 hours?
Input:  iceberg.silver.encounters (inpatient and ICU visits) and silver.patients.
Output: iceberg.gold.los_risk_model, one row per run: held-out metrics of the
        network and of a baseline, and the fitted network as JSON, which the
        website assistant scores with spark/ml/mlp_export.py.

Features are facts known at admission: visit type, department, sex, age, urgent or
planned, the diagnosis chapter, and how often earlier (training) admissions with the
same three-character ICD-10 code stayed long. Labs and vital signs are not used: the
generator simulates them without any link to the stay. Emergency visits that go home
are left out; they are never long and would only flatter the score.

A visit still in hospital at --as-of is a positive example once it has lasted more
than 72 hours and is left out otherwise, because its label is not known yet.

The simulated hospital replays an admission of 52 weeks earlier on days without data
(generators/hospital_model.py). Train and test are therefore split by day of that
364-day cycle, so a real admission and its replay are never on both sides.

The stays are copied from real admissions, the patients are simulated. Not clinical advice.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from spark.common.schema_evolution import add_missing_columns


LOG = logging.getLogger(__name__)
JOB = "los_risk_mlp"
TABLE = "los_risk_model"
DDL = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "create_ml_tables.sql"
LONG_STAY_HOURS = 72.0
ADMISSION_TYPES = ("inpatient", "icu")
CATEGORICAL = ("encounter_type", "department", "gender", "urgency", "diagnosis_group")
NUMERIC = ("age", "diagnosis_rate")
RAW_INPUTS = ("encounter_type", "department", "gender", "age", "diagnosis_code", "urgent")
# A code's long-stay rate counts as this many average visits more, so a rare code stays near the average.
DIAGNOSIS_PRIOR_VISITS = 20
HOSPITAL_UTC_HOURS = 7
REPLAY_DAYS = 364
HIDDEN_LAYERS = (16, 8)
# Metrics on the stream visits of the test split alone (the nightly recompute adds them to Silver).
STREAM_METRIC_COLUMNS = {"stream_test_rows": "BIGINT", "stream_mlp_auc": "DOUBLE", "stream_mlp_brier": "DOUBLE",
                         "stream_baseline_auc": "DOUBLE"}


def labelled_visits(encounters, patients, *, as_of):
    """One row per admission with a known label (stay longer than 72 hours or not)."""
    from pyspark.sql import functions as F

    from spark.common.icd10 import diagnosis_group

    cutoff = F.to_timestamp(F.lit(as_of.strftime("%Y-%m-%d %H:%M:%S")))
    discharged = F.col("discharge_time").isNotNull() & (F.col("discharge_time") <= cutoff)
    # Stay so far: a discharge after the cutoff is not known yet.
    end = F.when(discharged, F.col("discharge_time")).otherwise(cutoff)
    hours = (F.unix_timestamp(end) - F.unix_timestamp("admission_time")) / 3600.0
    sim_start, known = F.col("admission_time"), F.lit(True)
    if "sim_speed" in encounters.columns:
        # The live simulator can run fast or pause: Silver holds the stay on its own clock.
        live = F.col("sim_speed").isNotNull()
        hours = F.when(live & discharged, F.col("length_of_stay_hours")).otherwise(hours)
        known = discharged | (F.coalesce("sim_speed", F.lit(1)) <= 1)
        sim_start = F.coalesce("sim_admission_time", "admission_time")
    label = (F.when(discharged, (hours > LONG_STAY_HOURS).cast("double"))
             .when(hours > LONG_STAY_HOURS, F.lit(1.0)))   # still admitted: positive once past 72 h
    people = patients.select("patient_id", F.upper(F.trim("gender")).alias("gender"), "birth_year")
    # Silver part of the visit; tables written before the column existed are batch only.
    source = (F.coalesce(F.col("_source"), F.lit("batch")) if "_source" in encounters.columns
              else F.lit("batch")).alias("_source")
    code = F.col("diagnosis_code") if "diagnosis_code" in encounters.columns else F.lit(None).cast("string")
    urgent = F.col("urgent") if "urgent" in encounters.columns else F.lit(None).cast("boolean")
    local_day = F.to_date(sim_start + F.expr(f"INTERVAL {HOSPITAL_UTC_HOURS} HOURS"))
    return (encounters
            .where(F.lower(F.trim("encounter_type")).isin(*ADMISSION_TYPES) & known
                   & (F.col("admission_time") <= cutoff))
            .join(people, "patient_id", "left")
            .select("encounter_id",
                    F.lower(F.trim("encounter_type")).alias("encounter_type"),
                    "department",
                    F.coalesce("gender", F.lit("UNKNOWN")).alias("gender"),
                    (F.year("admission_time") - F.col("birth_year")).cast("double").alias("age"),
                    code.alias("diagnosis_code"), F.udf(diagnosis_group, "string")(code).alias("diagnosis_group"),
                    urgent.alias("urgent"),
                    F.when(urgent, "urgent").when(~urgent, "planned").otherwise("unknown").alias("urgency"),
                    F.pmod(F.datediff(local_day, F.lit("1970-01-01")), F.lit(REPLAY_DAYS)).alias("cycle_day"),
                    label.alias("label"), source)
            .where(F.col("label").isNotNull()))


def sample_and_split(visits, *, seed, test_fraction, max_rows, always_include=None):
    """Deterministic hash sample of at most about max_rows visits, then a train/test split by day of the cycle.

    ``always_include``: a boolean Column; matching visits are kept whatever the sample.
    """
    from pyspark.sql import functions as F

    total = visits.count()
    keep = min(1.0, max_rows / total) if total else 1.0
    hashed = (F.pmod(F.xxhash64("encounter_id", F.lit(seed)), F.lit(1_000_000))
              < F.lit(int(round(keep * 1_000_000))))
    sampled = visits.where(hashed if always_include is None else hashed | F.coalesce(always_include, F.lit(False)))
    test = F.pmod(F.xxhash64("cycle_day", F.lit(seed + 1)), F.lit(10_000)) < F.lit(int(round(test_fraction * 10_000)))
    return sampled.withColumn("split", F.when(test, F.lit("test")).otherwise(F.lit("train"))), total


def diagnosis_rates(train):
    """Long-stay rate of each diagnosis code in the training rows, drawn towards the average for rare codes."""
    from pyspark.sql import functions as F

    overall = float(train.agg(F.avg("label")).first()[0])
    rows = (train.where(F.col("diagnosis_code").isNotNull()).groupBy("diagnosis_code")
            .agg(F.sum("label").alias("long"), F.count(F.lit(1)).alias("visits")).collect())
    prior = DIAGNOSIS_PRIOR_VISITS
    return {"overall": overall, "codes": {row.diagnosis_code: (row.long + prior * overall) / (row.visits + prior)
                                          for row in rows}}


def with_diagnosis_rate(visits, rates):
    """Add ``diagnosis_rate``; a code the training rows do not have gets the average."""
    from pyspark.sql import functions as F

    overall = F.lit(rates["overall"])
    if not rates["codes"]:
        return visits.withColumn("diagnosis_rate", overall)
    table = visits.sparkSession.createDataFrame(list(rates["codes"].items()),
                                                "diagnosis_code string, diagnosis_rate double")
    return (visits.join(F.broadcast(table), "diagnosis_code", "left")
            .withColumn("diagnosis_rate", F.coalesce("diagnosis_rate", overall)))


def measured_columns(train_rows):
    """Numeric columns with at least one value in the training rows; the Imputer needs one."""
    from pyspark.sql import functions as F

    counts = train_rows.agg(*[F.count(name).alias(name) for name in NUMERIC]).first().asDict()
    return [name for name in NUMERIC if counts[name]]


def feature_pipeline(numeric):
    """StringIndexer → OneHotEncoder, Imputer → StandardScaler, then one vector (as in length_of_stay.py)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler

    indexed = [f"{name}_idx" for name in CATEGORICAL]
    encoded = [f"{name}_vec" for name in CATEGORICAL]
    imputed = [f"{name}_imp" for name in numeric]
    return Pipeline(stages=[
        StringIndexer(inputCols=list(CATEGORICAL), outputCols=indexed, handleInvalid="keep",
                      stringOrderType="alphabetAsc"),
        OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep", dropLast=False),
        Imputer(inputCols=list(numeric), outputCols=imputed, strategy="mean"),
        VectorAssembler(inputCols=imputed, outputCol="numeric"),
        StandardScaler(inputCol="numeric", outputCol="numeric_scaled", withMean=True, withStd=True),
        VectorAssembler(inputCols=encoded + ["numeric_scaled"], outputCol="features"),
    ])


def export_spec(feature_model):
    """The fitted feature stages as plain lists for mlp_export.encode()."""
    indexer, encoder, imputer, _, scaler, _ = feature_model.stages
    sizes = list(encoder.categorySizes)
    # dropLast=False with handleInvalid="keep" adds one slot for unknown values.
    categorical = [{"name": name, "labels": list(labels), "size": size + 1}
                   for name, labels, size in zip(CATEGORICAL, indexer.labelsArray, sizes)]
    surrogate = imputer.surrogateDF.first().asDict()
    numeric = [{"name": name, "impute": float(surrogate[name]), "mean": float(mean), "std": float(std)}
               for name, mean, std in zip(imputer.getInputCols(), scaler.mean.toArray(), scaler.std.toArray())]
    return {"categorical": categorical, "numeric": numeric}


def baseline_rates(train):
    """Long-stay rate per visit type and department, per visit type and overall (training rows)."""
    from pyspark.sql import functions as F

    by_pair = {f"{row.encounter_type}|{row.department}": float(row.rate) for row in
               train.groupBy("encounter_type", "department").agg(F.avg("label").alias("rate")).collect()}
    by_type = {row.encounter_type: float(row.rate) for row in
               train.groupBy("encounter_type").agg(F.avg("label").alias("rate")).collect()}
    overall = float(train.agg(F.avg("label")).first()[0])
    return {"by_type_department": by_pair, "by_type": by_type, "overall": overall}


def stream_metrics(scored):
    """AUC and Brier on the stream visits of the test split; None where they are undefined."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    test = scored.where((F.col("split") == "test") & (F.col("_source") == "stream"))
    row = test.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("label").alias("labels"),
                   F.avg((F.col("mlp_probability") - F.col("label")) ** 2).alias("brier")).first()
    both = row.labels == 2

    def auc(score):
        return float(BinaryClassificationEvaluator(rawPredictionCol=score, labelCol="label",
                                                   metricName="areaUnderROC").evaluate(test)) if both else None

    return dict(stream_test_rows=int(row.rows), stream_mlp_auc=auc("mlp_probability"),
                stream_mlp_brier=float(row.brier) if row.rows else None,
                stream_baseline_auc=auc("baseline_probability"))


def classification_metrics(frame, score):
    """ROC AUC; accuracy, precision, recall and F1 at 0.5; Brier score; calibration bins."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    auc = BinaryClassificationEvaluator(rawPredictionCol=score, labelCol="label",
                                        metricName="areaUnderROC").evaluate(frame)
    predicted = (F.col(score) >= 0.5).cast("double")
    row = frame.agg(F.avg((predicted == F.col("label")).cast("double")).alias("accuracy"),
                    F.avg((F.col(score) - F.col("label")) ** 2).alias("brier"),
                    F.sum(predicted * F.col("label")).alias("tp"), F.sum(predicted).alias("flagged"),
                    F.sum("label").alias("positives")).first()
    precision = float(row.tp / row.flagged) if row.flagged else None
    recall = float(row.tp / row.positives) if row.positives else None
    f1 = 2 * precision * recall / (precision + recall) if precision and recall else None
    # Calibration: mean predicted probability against the observed rate in ten bins.
    bins = (frame.groupBy(F.least(F.floor(F.col(score) * 10), F.lit(9)).alias("bin"))
            .agg(F.count(F.lit(1)).alias("visits"), F.avg(score).alias("predicted"), F.avg("label").alias("observed"))
            .orderBy("bin").collect())
    return {"auc": float(auc), "accuracy": float(row.accuracy), "brier": float(row.brier),
            "precision": precision, "recall": recall, "f1": f1,
            "calibration": [{"bin": int(b.bin), "visits": int(b.visits), "predicted": float(b.predicted),
                             "observed": float(b.observed)} for b in bins]}


def check_export(model, scored_test, rows=500):
    """The website's pure-Python scorer must reproduce Spark on held-out rows."""
    from spark.ml import mlp_export

    worst_feature = worst_probability = 0.0
    for row in scored_test.select(*RAW_INPUTS, "features", "mlp_probability").limit(rows).collect():
        record = mlp_export.prepare(model, {name: row[name] for name in RAW_INPUTS})
        vector = mlp_export.encode(model["features"], record)
        expected = row["features"].toArray()
        if len(vector) != len(expected):
            raise RuntimeError(f"exported encoder makes {len(vector)} features, Spark {len(expected)}")
        worst_feature = max([worst_feature] + [abs(a - b) for a, b in zip(vector, expected)])
        worst_probability = max(worst_probability,
                                abs(mlp_export.probability(model["network"], vector) - row["mlp_probability"]))
    if worst_feature > 1e-9 or worst_probability > 1e-6:
        raise RuntimeError(f"exported model differs from Spark: features {worst_feature}, "
                           f"probability {worst_probability}")
    return {"feature_max_abs_diff": worst_feature, "probability_max_abs_diff": worst_probability}


def train(frame, *, seed, max_iter):
    """Fit the feature stages and the network on the train split; score the test split."""
    from pyspark.ml.classification import MultilayerPerceptronClassifier
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    train_rows = frame.where(F.col("split") == "train")
    test_rows = frame.where(F.col("split") == "test")
    numeric = measured_columns(train_rows)
    unused = sorted(set(NUMERIC) - set(numeric))
    if unused:
        LOG.warning("job=%s numeric columns without any value in the training rows: %s", JOB, unused)
    features = feature_pipeline(numeric).fit(train_rows)
    prepared = features.transform(train_rows).cache()
    width = len(prepared.select("features").first()["features"])
    layers = [width, *HIDDEN_LAYERS, 2]
    network = MultilayerPerceptronClassifier(featuresCol="features", labelCol="label", layers=layers,
                                             maxIter=max_iter, seed=seed).fit(prepared)
    prepared.unpersist()
    scored = (network.transform(features.transform(test_rows))
              .withColumn("mlp_probability", vector_to_array("probability")[1]))
    return features, network, layers, scored


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--as-of", default=os.environ.get("GOLD_AS_OF"),
                        help="UTC cutoff of the labels (default: GOLD_AS_OF)")
    parser.add_argument("--seed", type=int, default=int(os.environ.get("ML_SEED", "42")))
    parser.add_argument("--test-fraction", type=float, default=0.2)
    parser.add_argument("--max-rows", type=int, default=int(os.environ.get("ML_MAX_ROWS", "200000")),
                        help="hash sample of at most about this many visits")
    parser.add_argument("--max-iter", type=int, default=100)
    parser.add_argument("--report", type=Path, help="optional JSON report path")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args.catalog):
        parser.error("--catalog must be a simple SQL identifier")
    if not args.as_of:
        parser.error("--as-of or GOLD_AS_OF is required")
    try:
        instant = datetime.fromisoformat(args.as_of.replace("Z", "+00:00"))
    except ValueError:
        instant = None
    if instant is None or instant.tzinfo is None:
        parser.error("--as-of must be an ISO time with a UTC offset")
    args.as_of = instant.astimezone(timezone.utc).replace(tzinfo=None)
    if not 0.0 < args.test_fraction < 1.0 or args.max_rows < 100 or args.max_iter < 1:
        parser.error("--test-fraction in (0, 1), --max-rows >= 100 and --max-iter >= 1 are required")
    return args


def run(spark, args, run_id):
    from pyspark.sql import functions as F

    started = time.monotonic()
    silver = {name: spark.table(f"{args.catalog}.silver.{name}")
              for name in ("encounters", "patients")}
    # Every stream visit is trained on, so the nightly model really sees the new data.
    visits, labelled_total = sample_and_split(
        labelled_visits(silver["encounters"], silver["patients"], as_of=args.as_of),
        seed=args.seed, test_fraction=args.test_fraction, max_rows=args.max_rows,
        always_include=F.col("_source") == "stream")
    visits = visits.cache()
    counts = {row["split"]: row["count"] for row in visits.groupBy("split").count().collect()}
    if counts.get("train", 0) < 50 or counts.get("test", 0) < 10:
        raise RuntimeError(f"too few labelled visits: {counts}; run the batch pipeline first")
    if visits.where(F.col("split") == "train").select("label").distinct().count() < 2:
        raise RuntimeError("the training visits have a single label; nothing to learn")
    rates = diagnosis_rates(visits.where(F.col("split") == "train"))
    frame = with_diagnosis_rate(visits, rates).cache()

    features, network, layers, scored = train(frame, seed=args.seed, max_iter=args.max_iter)
    baseline = baseline_rates(frame.where(F.col("split") == "train"))
    by_pair = F.create_map(*[item for key, rate in baseline["by_type_department"].items()
                             for item in (F.lit(key), F.lit(rate))])
    by_type = F.create_map(*[item for key, rate in baseline["by_type"].items() for item in (F.lit(key), F.lit(rate))])
    pair = F.concat_ws("|", "encounter_type", "department")
    scored = scored.withColumn("baseline_probability", F.coalesce(
        F.element_at(by_pair, pair), F.element_at(by_type, F.col("encounter_type")),
        F.lit(baseline["overall"]))).cache()
    metrics = {"mlp": classification_metrics(scored, "mlp_probability"),
               "baseline": classification_metrics(scored, "baseline_probability")}
    stream = stream_metrics(scored)
    test_by_type = {row.encounter_type: {"visits": row.visits, "long_stay_rate": float(row.rate)} for row in
                    scored.groupBy("encounter_type").agg(F.count(F.lit(1)).alias("visits"),
                                                         F.avg("label").alias("rate")).collect()}

    model = {"version": 1, "model_run_id": run_id, "long_stay_hours": LONG_STAY_HOURS,
             "features": export_spec(features), "diagnosis_rates": rates,
             "network": {"layers": layers, "weights": [float(value) for value in network.weights.toArray()]},
             "baseline": baseline, "metrics": metrics,
             "note": "Stays copied from real admissions, simulated patients. Not a diagnosis."}
    parity = check_export(model, scored)

    # Only this job's table from the shared ML DDL file.
    ddl = next(part.strip() for part in DDL.read_text(encoding="utf-8").split(";")
               if f"iceberg.gold.{TABLE} (" in part)
    spark.sql(ddl.replace("iceberg.gold.", f"{args.catalog}.gold."))
    add_missing_columns(spark, f"{args.catalog}.gold.{TABLE}", STREAM_METRIC_COLUMNS)
    row = spark.createDataFrame([(
        run_id, LONG_STAY_HOURS, counts["train"], counts["test"], baseline["overall"],
        metrics["mlp"]["auc"], metrics["mlp"]["accuracy"], metrics["mlp"]["brier"],
        metrics["baseline"]["auc"], metrics["baseline"]["accuracy"], metrics["baseline"]["brier"],
        json.dumps(layers), json.dumps(model, separators=(",", ":")), *stream.values())],
        "model_run_id string, long_stay_hours double, train_rows long, test_rows long, positive_rate double, "
        "mlp_auc double, mlp_accuracy double, mlp_brier double, baseline_auc double, baseline_accuracy double, "
        "baseline_brier double, layers string, model_json string, "
        + ", ".join(f"{name} {kind.lower()}" for name, kind in STREAM_METRIC_COLUMNS.items()))
    row.withColumn("trained_at", F.current_timestamp()).writeTo(f"{args.catalog}.gold.{TABLE}").append()
    frame.unpersist()
    visits.unpersist()
    scored.unpersist()
    return dict(job=JOB, model_run_id=run_id, labelled_visits=labelled_total, split_rows=counts,
                layers=layers, metrics=metrics, stream_metrics=stream, test_by_type=test_by_type,
                export_check=parity,
                as_of=args.as_of.isoformat() + "Z", seed=args.seed, max_rows=args.max_rows,
                duration_seconds=round(time.monotonic() - started, 2))


def main(argv=None):
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = create_spark_session("hospital-lake-los-mlp", SparkConfig.from_env())
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        report = run(spark, args, uuid.uuid4().hex[:12])
        LOG.info("job=%s report=%s", JOB, json.dumps(report, sort_keys=True))
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
