"""Length-of-stay prediction with a Spark ML Pipeline (plan.md Optional E, P3).

Input:  iceberg.silver.encounters + iceberg.silver.patients
Output: iceberg.gold.length_of_stay_predictions (full overwrite per run) and a
        saved PipelineModel (ML_MODEL_PATH).

The goal is a working, reproducible pipeline that consumes the Lakehouse, not a
clinically useful model: a regularised linear regression over a handful of
admission-time features. Predictions are synthetic-data estimates only.
"""

import argparse
import json
import logging
import math
import os
import re
import time
import uuid
from pathlib import Path


LOG = logging.getLogger(__name__)
JOB = "length_of_stay_ml"
TABLE = "length_of_stay_predictions"
DDL = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "create_ml_tables.sql"
DEFAULT_MODEL_PATH = "/tmp/models/length_of_stay"

CATEGORICAL = ("department", "encounter_type", "gender")
NUMERIC = ("age_at_admission", "admit_hour", "admit_dow", "is_weekend")
SPLITS = ("train", "test", "admitted")


def build_features(encounters, patients):
    """One row per encounter with admission-time features and the LOS label.

    Only facts known at admission are features; length_of_stay_hours is the
    label, null for still-admitted encounters (they are scored, not trained on).
    """
    from pyspark.sql import functions as F

    people = patients.select("patient_id", "gender", "birth_year")
    joined = encounters.join(people, "patient_id", "left")
    return joined.select(
        "encounter_id",
        "department",
        "encounter_type",
        F.coalesce(F.col("gender"), F.lit("UNKNOWN")).alias("gender"),  # Silver stores upper case
        "admission_time",
        "status",
        (F.year("admission_time") - F.col("birth_year")).cast("double").alias("age_at_admission"),
        F.hour("admission_time").cast("double").alias("admit_hour"),
        F.dayofweek("admission_time").cast("double").alias("admit_dow"),
        F.dayofweek("admission_time").isin(1, 7).cast("double").alias("is_weekend"),
        F.when((F.col("status") == "discharged") & (F.col("length_of_stay_hours") >= 0),
               F.col("length_of_stay_hours")).cast("double").alias("label"),
    )


def assign_split(features, *, seed, test_fraction):
    """Deterministic hash split, independent of partitioning and reruns."""
    from pyspark.sql import functions as F

    bucket = F.pmod(F.xxhash64(F.col("encounter_id"), F.lit(seed)), F.lit(10_000))
    return features.withColumn(
        "split",
        F.when(F.col("label").isNull(), F.lit("admitted"))
         .when(bucket < F.lit(int(round(test_fraction * 10_000))), F.lit("test"))
         .otherwise(F.lit("train")))


def feature_stages():
    """Imputer → StringIndexer → OneHotEncoder → VectorAssembler (shared by every model)."""
    from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler

    indexed = [f"{name}_idx" for name in CATEGORICAL]
    encoded = [f"{name}_vec" for name in CATEGORICAL]
    return [
        Imputer(inputCols=["age_at_admission"], outputCols=["age_imputed"], strategy="median"),
        StringIndexer(inputCols=list(CATEGORICAL), outputCols=indexed, handleInvalid="keep"),
        OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep"),
        VectorAssembler(inputCols=encoded + ["age_imputed", *NUMERIC[1:]], outputCol="features"),
    ]


def build_pipeline(reg_param=0.1, max_iter=50):
    """Feature stages → LinearRegression; returns (pipeline, regression stage)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.regression import LinearRegression

    regression = LinearRegression(featuresCol="features", labelCol="label", predictionCol="prediction",
                                  regParam=reg_param, maxIter=max_iter)
    return Pipeline(stages=[*feature_stages(), regression]), regression


def clip_non_negative(frame):
    """A stay cannot be negative; linear extrapolation can be."""
    from pyspark.sql import functions as F

    return frame.withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))


def regression_metrics(scored_test):
    from pyspark.ml.evaluation import RegressionEvaluator

    evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction")
    return {name: evaluator.setMetricName(name).evaluate(scored_test) for name in ("rmse", "mae", "r2")}


def reference_metrics(train, test):
    """Mean-only baseline and per-encounter_type mean.

    The batch generator draws each stay uniformly from a fixed range per
    encounter_type, so the per-type training mean is close to the best possible
    squared-error predictor: its R² is the practical ceiling for this data.
    """
    from pyspark.sql import functions as F

    train_mean = train.agg(F.avg("label")).first()[0]
    baseline = test.agg(F.avg((F.col("label") - F.lit(train_mean)) ** 2)).first()[0]
    type_means = train.groupBy("encounter_type").agg(F.avg("label").alias("type_mean"))
    by_type = (test.join(type_means, "encounter_type", "left")
               .select("label", F.coalesce("type_mean", F.lit(train_mean)).alias("prediction")))
    ceiling = regression_metrics(by_type)
    return {"baseline_rmse": math.sqrt(baseline), "train_mean_label": train_mean,
            "encounter_type_mean_rmse": ceiling["rmse"], "encounter_type_mean_r2": ceiling["r2"]}


def train_and_evaluate(split_frame, *, min_train_rows=50, reg_param=0.1, max_iter=50,
                       tune=True, compare_forest=True, seed=42):
    """Fit on train rows only, score every row, and evaluate on held-out test rows.

    tune: TrainValidationSplit over regParam × elasticNetParam (inside train).
    compare_forest: also fit a RandomForestRegressor and report its test metrics.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.evaluation import RegressionEvaluator
    from pyspark.ml.regression import RandomForestRegressor
    from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
    from pyspark.sql import functions as F

    train = split_frame.where(F.col("split") == "train")
    test = split_frame.where(F.col("split") == "test")
    counts = {name: 0 for name in SPLITS}
    counts.update({row["split"]: row["count"] for row in split_frame.groupBy("split").count().collect()})
    if counts["train"] < min_train_rows:
        raise RuntimeError(f"need at least {min_train_rows} discharged training encounters, "
                           f"found {counts['train']}; run the batch pipeline first")
    if counts["test"] == 0:
        raise RuntimeError("test split is empty; increase --test-fraction or input size")

    pipeline, regression = build_pipeline(reg_param, max_iter)
    tuning = None
    if tune:
        grid = (ParamGridBuilder()
                .addGrid(regression.regParam, [0.0, 0.1, 1.0])
                .addGrid(regression.elasticNetParam, [0.0, 0.5])
                .build())
        search = TrainValidationSplit(estimator=pipeline, estimatorParamMaps=grid, trainRatio=0.8,
                                      evaluator=RegressionEvaluator(labelCol="label", metricName="rmse"),
                                      seed=seed)
        search_model = search.fit(train)
        model = search_model.bestModel  # refit on the whole train split
        best = model.stages[-1]
        tuning = {"grid_size": len(grid), "validation_rmse_min": min(search_model.validationMetrics),
                  "best_reg_param": best.getRegParam(), "best_elastic_net_param": best.getElasticNetParam()}
    else:
        model = pipeline.fit(train)

    scored = clip_non_negative(model.transform(split_frame))
    metrics = regression_metrics(scored.where(F.col("split") == "test"))
    metrics.update(reference_metrics(train, test))
    if tuning:
        metrics.update(tuning)
    if compare_forest:
        forest = Pipeline(stages=[*feature_stages(), RandomForestRegressor(
            featuresCol="features", labelCol="label", numTrees=30, maxDepth=6, seed=seed)]).fit(train)
        forest_metrics = regression_metrics(forest.transform(test))
        metrics.update({f"random_forest_{name}": value for name, value in forest_metrics.items()})
    return model, scored, counts, metrics


def prediction_rows(scored, *, run_id):
    """Columns of gold.length_of_stay_predictions."""
    from pyspark.sql import functions as F

    return scored.select(
        "encounter_id", "department", "encounter_type", "admission_time", "split",
        F.col("label").alias("actual_length_of_stay_hours"),
        F.col("prediction").alias("predicted_length_of_stay_hours"),
        F.lit(run_id).alias("model_run_id"),
        F.current_timestamp().alias("trained_at"),
    )


def verify_reload(model_path, split_frame, scored):
    """Reload the saved PipelineModel and require identical test predictions."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    test = split_frame.where(F.col("split") == "test")
    reloaded = (clip_non_negative(PipelineModel.load(model_path).transform(test))
                .select("encounter_id", F.col("prediction").alias("reloaded")))
    original = scored.where(F.col("split") == "test").select("encounter_id", "prediction")
    joined = original.join(reloaded, "encounter_id", "full_outer")
    mismatches = joined.where(F.col("prediction").isNull() | F.col("reloaded").isNull()
                              | (F.abs(F.col("prediction") - F.col("reloaded")) > 1e-9)).count()
    if mismatches:
        raise RuntimeError(f"reloaded model disagrees on {mismatches} test predictions")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--model-path", default=os.environ.get("ML_MODEL_PATH", DEFAULT_MODEL_PATH))
    parser.add_argument("--seed", type=int, default=int(os.environ.get("ML_SEED", "42")))
    parser.add_argument("--test-fraction", type=float, default=float(os.environ.get("ML_TEST_FRACTION", "0.2")))
    parser.add_argument("--min-train-rows", type=int, default=50)
    parser.add_argument("--reg-param", type=float, default=0.1)
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument("--report", type=Path, help="optional JSON report path")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args.catalog):
        parser.error("--catalog must be a simple SQL identifier")
    if not 0.0 < args.test_fraction < 1.0:
        parser.error("--test-fraction must be between 0 and 1")
    if args.min_train_rows < 1 or args.max_iter < 1 or args.reg_param < 0:
        parser.error("--min-train-rows/--max-iter must be positive and --reg-param non-negative")
    return args


def main(argv=None):
    from pyspark.sql import functions as F

    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    started = time.monotonic()
    run_id = uuid.uuid4().hex[:12]
    spark = create_spark_session("hospital-lake-ml-los", SparkConfig.from_env())
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        encounters = spark.table(f"{args.catalog}.silver.encounters")
        patients = spark.table(f"{args.catalog}.silver.patients")
        features = assign_split(build_features(encounters, patients),
                                seed=args.seed, test_fraction=args.test_fraction).cache()
        input_rows = features.count()
        missing_age = features.where(F.col("age_at_admission").isNull()).count()

        model, scored, counts, metrics = train_and_evaluate(
            features, min_train_rows=args.min_train_rows,
            reg_param=args.reg_param, max_iter=args.max_iter, seed=args.seed)
        model.write().overwrite().save(args.model_path)
        verify_reload(args.model_path, features, scored)

        ddl = DDL.read_text(encoding="utf-8").replace("iceberg.gold.", f"{args.catalog}.gold.")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.gold")
        for statement in ddl.split(";"):
            if statement.strip():
                spark.sql(statement.strip())
        output = prediction_rows(scored, run_id=run_id)
        # Check before committing so a bad run never replaces the live snapshot.
        pending_rows = output.count()
        if pending_rows != input_rows:
            raise RuntimeError(f"{pending_rows} prediction rows for {input_rows} encounters; not writing")
        output.writeTo(f"{args.catalog}.gold.{TABLE}").overwrite(F.lit(True))
        output_rows = spark.table(f"{args.catalog}.gold.{TABLE}").count()
        if output_rows != input_rows:
            raise RuntimeError(f"wrote {output_rows} prediction rows for {input_rows} encounters")

        report = dict(job=JOB, model_run_id=run_id, input_rows=input_rows, output_rows=output_rows,
                      missing_age_rows=missing_age, split_rows=counts,
                      metrics={k: round(v, 4) for k, v in metrics.items()},
                      model_path=args.model_path, seed=args.seed, test_fraction=args.test_fraction,
                      duration_seconds=round(time.monotonic() - started, 2))
        LOG.info("job=%s report=%s", JOB, json.dumps(report, sort_keys=True))
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
