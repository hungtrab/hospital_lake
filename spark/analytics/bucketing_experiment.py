"""Storage-partitioned join experiment: Iceberg bucket(N, encounter_id) vs plain tables.

Copies silver.lab_results and silver.vitals into iceberg.experiments.* partitioned
by bucket(N, encounter_id), then joins labs to vitals on encounter_id both ways
with broadcast joins disabled and the storage-partitioned-join settings on. For
each variant it records the formatted plan, how many shuffle Exchanges on
encounter_id it contains, and the wall time of the same aggregate. The copies
are dropped afterwards unless --keep is given. Silver tables are never changed
(their partition spec is a shared contract).

If Spark still plans an Exchange for the bucketed join, the report says so; the
point is to measure, not to assume.
"""
import argparse
import contextlib
import io
import json
import re
import time
from pathlib import Path

SOURCES = {"lab_results": "iceberg.silver.lab_results", "vitals": "iceberg.silver.vitals"}
NAMESPACE = "iceberg.experiments"
SPJ_SETTINGS = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
}
# explain(mode="formatted") lists each Exchange node with its partitioning on an
# "Arguments: hashpartitioning(<key>#id, n)" line.
SHUFFLE = re.compile(r"Arguments: hashpartitioning\(encounter_id#")


def formatted_plan(frame):
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        frame.explain(mode="formatted")
    return buffer.getvalue()


def shuffle_exchanges(plan):
    """Shuffle Exchanges keyed on encounter_id in a formatted plan."""
    return len(SHUFFLE.findall(plan))


def join_frame(spark, labs, vitals):
    from pyspark.sql import functions as F

    left = spark.table(labs).select("encounter_id", "is_abnormal")
    right = spark.table(vitals).select("encounter_id", "heart_rate")
    return (left.join(right, "encounter_id")
            .agg(F.count(F.lit(1)).alias("pairs"),
                 F.sum(F.col("is_abnormal").cast("int")).alias("abnormal_pairs"),
                 F.avg("heart_rate").alias("mean_heart_rate")))


def measure(spark, labs, vitals, repeats):
    frame = join_frame(spark, labs, vitals)
    plan = formatted_plan(frame)
    timings = []
    result = None
    for _ in range(repeats):
        started = time.monotonic()
        result = frame.collect()[0].asDict()
        timings.append(round(time.monotonic() - started, 3))
    return dict(shuffle_exchanges=shuffle_exchanges(plan), seconds=timings,
                best_seconds=min(timings), result=result), plan


def bucketed_name(name):
    return f"{NAMESPACE}.{name}_bucketed"


def create_bucketed(spark, buckets):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    for name, source in SOURCES.items():
        target = bucketed_name(name)
        spark.sql(f"DROP TABLE IF EXISTS {target} PURGE")
        spark.sql(f"CREATE TABLE {target} USING iceberg PARTITIONED BY (bucket({int(buckets)}, encounter_id)) "
                  f"TBLPROPERTIES ('format-version'='2') AS SELECT * FROM {source}")
    return {name: bucketed_name(name) for name in SOURCES}


def drop_bucketed(spark):
    """Remove every copy (even after a partial create); drop the namespace only if empty.

    Other tables in iceberg.experiments are left alone, and their presence must not
    turn a successful run (or the original error) into a namespace error.
    """
    for name in SOURCES:
        spark.sql(f"DROP TABLE IF EXISTS {bucketed_name(name)} PURGE")
    existing = {row[0] for row in spark.sql("SHOW NAMESPACES IN iceberg").collect()}
    if NAMESPACE.split(".", 1)[1] in existing and not spark.sql(f"SHOW TABLES IN {NAMESPACE}").collect():
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")


def run(spark, *, buckets=16, repeats=3, keep=False, output_dir=None):
    for key, value in SPJ_SETTINGS.items():
        spark.conf.set(key, value)
    report = dict(job="bucketing_experiment", buckets=buckets, settings=SPJ_SETTINGS,
                  rows={name: spark.table(source).count() for name, source in SOURCES.items()})
    try:
        created = create_bucketed(spark, buckets)
        plain, plain_plan = measure(spark, SOURCES["lab_results"], SOURCES["vitals"], repeats)
        bucketed, bucketed_plan = measure(spark, created["lab_results"], created["vitals"], repeats)
    finally:
        if not keep:
            drop_bucketed(spark)
    if plain["result"] != bucketed["result"]:
        raise RuntimeError(f"bucketed join changed the answer: {plain['result']} vs {bucketed['result']}")
    report.update(plain=plain, bucketed=bucketed, kept_tables=keep,
                  plans=dict(plain=plain_plan, bucketed=bucketed_plan),
                  exchange_removed=bucketed["shuffle_exchanges"] < plain["shuffle_exchanges"])
    if output_dir:
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir/"bucketing-plain-plan.txt").write_text(plain_plan)
        (output_dir/"bucketing-bucketed-plan.txt").write_text(bucketed_plan)
        (output_dir/"bucketing.json").write_text(json.dumps({k: v for k, v in report.items() if k != "plans"},
                                                            indent=2, default=str) + "\n")
    return report


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--buckets", type=int, default=16)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--keep", action="store_true", help="keep the iceberg.experiments copies")
    parser.add_argument("--output-dir", help="also write the report and plans here (make spark-bucketing "
                                             "saves them on the host instead)")
    args = parser.parse_args(argv)
    if not 2 <= args.buckets <= 256 or not 1 <= args.repeats <= 10:
        parser.error("buckets must be 2..256 and repeats 1..10")
    return args


def main(argv=None):
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    spark = create_spark_session("hospital-lake-bucketing", SparkConfig.from_env())
    try:
        report = run(spark, buckets=args.buckets, repeats=args.repeats, keep=args.keep,
                     output_dir=args.output_dir)
        summary = {k: report[k] for k in ("job", "buckets", "rows", "exchange_removed")}
        for variant in ("plain", "bucketed"):  # Python 3.8 image: no dict | dict
            summary[variant] = {k: report[variant][k] for k in ("shuffle_exchanges", "best_seconds")}
        print(json.dumps(summary, default=str), flush=True)
        # Full report with both plans on one line, for scripts/spark_advanced.py.
        print(json.dumps(dict(report, job="bucketing_experiment_full", plans=report["plans"]), default=str),
              flush=True)
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
