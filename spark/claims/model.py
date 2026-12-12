"""Will a stay last more than three days? A small neural network on what is known at admission.

Three periods, so that nothing is judged on what it was made from:
  January-June 2025    long-stay rate of every diagnosis, requested procedure and hospital
  July-December 2025   training of the network, with those rates among its inputs
  January-March 2026   test

Compared with the long-stay rate of the specialty. Days in intensive care, cost, the performed procedure
and the ending are known only at discharge and are no inputs.

    spark-submit spark/claims/model.py
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
import time
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from spark.claims.batch import LONG_STAY, SPLIT, TABLES
from spark.claims.predict import GROUPS, RATES, WARDS, probability, vector

LOG = logging.getLogger(__name__)
TRAIN_FROM, TEST_FROM = dt.date(2025, 7, 1), dt.date(2026, 1, 1)
PRIOR = 50                         # a rare code counts as the average until it was seen about this often
SEED = 42


def labelled(stays, split):
    """label 1: longer than three days. A stay still open at the split counts when that is already certain."""
    from pyspark.sql import functions as F

    waited = F.datediff(F.lit(split), "admitted_on")
    return (stays.withColumn("label", F.when(F.col("stay_days").isNotNull(), (F.col("stay_days") > LONG_STAY).cast("int"))
                             .when(waited > LONG_STAY, 1))
            .where("label IS NOT NULL").where(waited > LONG_STAY))


def _keys():
    from pyspark.sql import functions as F

    return {"specialty": F.col("specialty"), "diagnosis": F.substring("diagnosis", 1, 3),
            "procedure": F.col("requested_procedure"), "hospital": F.col("hospital")}


def rates(rows) -> dict:
    from pyspark.sql import functions as F

    overall = rows.agg(F.avg("label")).first()[0]
    result = {"overall": overall}
    for name, key in _keys().items():
        result[name] = {r["k"]: (r["s"] + PRIOR * overall) / (r["n"] + PRIOR) for r in rows.groupBy(key.alias("k")).agg(
            F.sum("label").alias("s"), F.count("*").alias("n")).collect()}
    return result


def features(rows, table):
    """Must stay equal to spark/claims/predict.py `vector`."""
    from pyspark.ml.functions import array_to_vector
    from pyspark.sql import functions as F

    spark = rows.sparkSession
    rows = rows.select("label", "age", "sex", "urgent", "specialty", "diagnosis", "diagnosis_group", "requested_procedure",
                       "hospital", *(key.alias(f"_{name}") for name, key in _keys().items()))
    for name in RATES:
        lookup = spark.createDataFrame(list(table[name].items()), f"_{name} string, {name}_rate double")
        rows = rows.join(F.broadcast(lookup), f"_{name}", "left").fillna({f"{name}_rate": table["overall"]})
    values = [F.col("age") / 50.0 - 1.0, (F.col("sex") == "M").cast("double"), F.col("urgent").cast("double"),
              *((F.col("specialty") == w).cast("double") for w in WARDS),
              *((F.col("diagnosis_group") == g).cast("double") for g in GROUPS),
              *(4.0 * F.col(f"{name}_rate") - 2.0 for name in RATES)]
    base = spark.createDataFrame(list(table["specialty"].items()), "_specialty string, baseline double")
    return (rows.join(F.broadcast(base), "_specialty", "left").fillna({"baseline": table["overall"]})
            .withColumn("features", array_to_vector(F.array(*(v.cast("double") for v in values)))))


def _sample(rows, most):
    count = rows.count()
    return rows.sample(False, most / count, SEED) if count > most else rows


def _scores(scored, column):
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    auc = BinaryClassificationEvaluator(rawPredictionCol=column, labelCol="label").evaluate(scored)
    found = scored.agg(F.avg(((F.col(column) >= 0.5).cast("int") == F.col("label")).cast("double")),
                       F.avg(F.pow(F.col(column) - F.col("label"), 2))).first()
    return dict(auc=auc, accuracy=found[0], brier=found[1])


def train(rows, *, max_rows: int, max_iter: int) -> dict:
    from pyspark.ml.classification import MultilayerPerceptronClassifier
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    table = rates(rows.where(F.col("admitted_on") < F.lit(TRAIN_FROM)))
    middle = rows.where((F.col("admitted_on") >= F.lit(TRAIN_FROM)) & (F.col("admitted_on") < F.lit(TEST_FROM)))
    training = features(_sample(middle, max_rows), table).select("label", "features").repartition(4).persist()
    test = features(_sample(rows.where(F.col("admitted_on") >= F.lit(TEST_FROM)), max_rows), table)
    inputs = len(training.first()["features"])
    network = MultilayerPerceptronClassifier(layers=[inputs, 24, 12, 2], maxIter=max_iter, seed=SEED, blockSize=256,
                                             labelCol="label").fit(training)
    scored = network.transform(test).withColumn("score", vector_to_array("probability")[1]).persist()
    result = dict(rates=table, network=dict(layers=network.getLayers(), weights=[float(w) for w in network.weights]))
    largest = max(abs(r["score"] - probability(result["network"], vector(
        table, r["age"], r["sex"], r["urgent"], r["specialty"], r["diagnosis"], r["requested_procedure"], r["hospital"])))
        for r in scored.limit(300).collect())
    ours, simple = _scores(scored, "score"), _scores(scored, "baseline")
    bands = [dict(r.asDict()) for r in scored.groupBy(F.least(F.floor(F.col("score") * 10), F.lit(9)).alias("band")).agg(
        F.avg("score").alias("predicted"), F.avg("label").alias("actual"), F.count("*").alias("stays")).orderBy("band").collect()]
    result["metrics"] = dict(**ours, baseline=simple, largest_difference=largest, calibration=bands,
                             training_rows=training.count(), test_rows=scored.count(),
                             long_share=scored.agg(F.avg("label")).first()[0])
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--target", default="s3a://warehouse/claims/_model/long_stay.json")
    parser.add_argument("--max-rows", type=int, default=500_000)
    parser.add_argument("--max-iter", type=int, default=120)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from generators.hospital_model import object_store
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("claims-model")
    try:
        started = time.monotonic()
        result = train(labelled(spark.table(TABLES["stays"]), SPLIT), max_rows=args.max_rows, max_iter=args.max_iter)
        if result["metrics"]["largest_difference"] > 1e-6:
            raise RuntimeError("the exported network does not give the answers of Spark")
        result["metrics"]["trained_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with object_store().open_output_stream(args.target.split("://", 1)[1]) as stream:
            stream.write(json.dumps(result, allow_nan=False).encode())
        print(json.dumps(dict(job="claims_model", seconds=round(time.monotonic() - started, 1), **result["metrics"])),
              flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
