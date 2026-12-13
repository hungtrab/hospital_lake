"""Join strategy experiment: broadcast vs sort-merge, and the order of a three-way join.

Read-only. Input is iceberg.silver.{encounters,lab_results,vitals} or, with
--parquet-dir, the Parquet files written by generators/batch_generator. Nothing
is written to the lakehouse; the report (and the formatted plans, with
--output-dir) go to stdout and local files.

Experiment 1, broadcast join. Lab results joined to their encounter, counted per
department. Variant ``automatic`` keeps the session's size threshold (Spark's
default is 10 MB), so Spark picks the strategy itself; ``sort_merge`` disables
automatic broadcast, so both sides are shuffled on encounter_id; ``broadcast``
hints the encounter side with F.broadcast, so only the small side is copied to
every executor and the lab results are not shuffled at all.

Experiment 2, multi-join order. Lab results x vitals x encounters for one
department. Spark keeps the written order of inner joins unless the cost based
optimiser is on, so the order matters:

* ``late_filter``: labs join vitals first (every lab paired with every vital of
  the same encounter), then the department filter;
* ``early_filter``: the filtered encounters first, so only that department's
  labs and vitals take part;
* ``pre_aggregated``: labs and vitals are summed per encounter before the
  joins, so no lab x vital pairs are built; the same totals follow from
  sum(n_labs * n_vitals).

The hinted and the join-order variants run with automatic broadcast off, so
they measure only the hint and only the order. For each order the report also
gives the rows produced by the first join.

Every variant of an experiment must return the same answer, or the run fails.
"""
import argparse
import contextlib
import io
import json
import re
import time
from pathlib import Path

JOB = "join_strategies"
TABLES = ("encounters", "lab_results", "vitals")
BROADCAST_OFF = {"spark.sql.autoBroadcastJoinThreshold": "-1"}
# Node names in explain(mode="formatted"), e.g. "(5) SortMergeJoin" or "BroadcastHashJoin".
PLAN_NODES = {"sort_merge_joins": re.compile(r"^\(\d+\) SortMergeJoin", re.M),
              "broadcast_hash_joins": re.compile(r"^\(\d+\) BroadcastHashJoin", re.M),
              "shuffle_exchanges": re.compile(r"^\(\d+\) Exchange$", re.M),
              "broadcast_exchanges": re.compile(r"^\(\d+\) BroadcastExchange$", re.M)}


def formatted_plan(frame):
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        frame.explain(mode="formatted")
    return buffer.getvalue()


def plan_summary(plan):
    """Count join and exchange nodes in a formatted plan (AQE may re-plan at run time)."""
    return {name: len(pattern.findall(plan)) for name, pattern in PLAN_NODES.items()}


def load_tables(spark, parquet_dir=None):
    """The three inputs as DataFrames, from Iceberg Silver or from generator Parquet.

    Generator encounters carry raw department spellings (ED, Cardio, ...); they
    are mapped with the Silver rule so departments match the Silver tables.
    """
    if parquet_dir is None:
        return {name: spark.table(f"iceberg.silver.{name}") for name in TABLES}
    from pyspark.sql import functions as F

    from spark.common.normalization import canonical_department

    base = Path(parquet_dir)
    tables = {name: spark.read.parquet(str(base/f"{name}.parquet")) for name in TABLES}
    tables["encounters"] = tables["encounters"].withColumn("department", canonical_department(F.col("department")))
    return tables


def labs_per_department(labs, encounters, broadcast=False):
    """Lab results and abnormal lab results per department of the encounter."""
    from pyspark.sql import functions as F

    departments = encounters.select("encounter_id", "department").where(F.col("department").isNotNull())
    if broadcast:
        departments = F.broadcast(departments)
    return (labs.select("encounter_id", "is_abnormal").join(departments, "encounter_id")
            .groupBy("department")
            .agg(F.count(F.lit(1)).alias("lab_results"),
                 F.sum(F.col("is_abnormal").cast("int")).alias("abnormal_results")))


def _pair_totals(frame):
    from pyspark.sql import functions as F

    return frame.agg(F.count(F.lit(1)).alias("pairs"),
                     F.sum(F.col("is_abnormal").cast("int")).alias("abnormal_pairs"),
                     F.sum("heart_rate").alias("heart_rate_sum"))


def late_filter(labs, vitals, encounters, department):
    """labs x vitals first, then the encounters of one department.

    Each order variant returns (output of its first join, final totals), so the
    report can show how many rows the first join hands to the second.
    """
    from pyspark.sql import functions as F

    pairs = labs.select("encounter_id", "is_abnormal").join(vitals.select("encounter_id", "heart_rate"),
                                                             "encounter_id")
    wanted = encounters.select("encounter_id", "department")
    return pairs, _pair_totals(pairs.join(wanted, "encounter_id").where(F.col("department") == department))


def early_filter(labs, vitals, encounters, department):
    """The department's encounters first, then their labs and vitals."""
    from pyspark.sql import functions as F

    wanted = encounters.where(F.col("department") == department).select("encounter_id")
    first = wanted.join(labs.select("encounter_id", "is_abnormal"), "encounter_id")
    return first, _pair_totals(first.join(vitals.select("encounter_id", "heart_rate"), "encounter_id"))


def pre_aggregated(labs, vitals, encounters, department):
    """Sum labs and vitals per encounter, then join: no lab x vital pairs are built."""
    from pyspark.sql import functions as F

    wanted = encounters.where(F.col("department") == department).select("encounter_id")
    lab_counts = labs.groupBy("encounter_id").agg(F.count(F.lit(1)).alias("n_labs"),
                                                  F.sum(F.col("is_abnormal").cast("int")).alias("n_abnormal"))
    vital_counts = vitals.groupBy("encounter_id").agg(F.count(F.lit(1)).alias("n_vitals"),
                                                      F.sum("heart_rate").alias("heart_rate_sum"))
    first = wanted.join(lab_counts, "encounter_id")
    joined = first.join(vital_counts, "encounter_id")
    # Each lab meets every vital of its encounter: a pair total is a product of per-encounter counts.
    return first, joined.agg(F.sum(F.col("n_labs") * F.col("n_vitals")).alias("pairs"),
                      F.sum(F.col("n_abnormal") * F.col("n_vitals")).alias("abnormal_pairs"),
                      F.sum(F.col("n_labs") * F.col("heart_rate_sum")).alias("heart_rate_sum"))


ORDER_VARIANTS = {"late_filter": late_filter, "early_filter": early_filter, "pre_aggregated": pre_aggregated}


def normalise(rows):
    """Collected rows as sorted plain dicts, floats rounded, so variants can be compared."""
    def clean(value):
        return round(value, 6) if isinstance(value, float) else value

    return sorted(({k: clean(v) for k, v in row.asDict().items()} for row in rows),
                  key=lambda row: json.dumps(row, sort_keys=True, default=str))


def measure(build, repeats):
    """Plan summary, wall times of `repeats` runs and the (normalised) answer.

    `build` returns a new DataFrame each time: collecting the same DataFrame
    twice reuses its shuffle files, so later runs would skip the shuffle that
    is being measured. One extra run before the timed ones warms up the JVM.
    """
    plan = formatted_plan(build())
    build().collect()
    seconds = []
    answer = None
    for _ in range(repeats):
        frame = build()
        started = time.monotonic()
        answer = normalise(frame.collect())
        seconds.append(round(time.monotonic() - started, 3))
    return dict(plan=plan_summary(plan), seconds=seconds, best_seconds=min(seconds), answer=answer), plan


@contextlib.contextmanager
def spark_conf(spark, settings):
    """Apply settings for the block and restore the previous values afterwards."""
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)


def busiest_department(encounters):
    from pyspark.sql import functions as F

    row = (encounters.where(F.col("department").isNotNull()).groupBy("department").count()
           .orderBy(F.desc("count"), "department").first())
    if row is None:
        raise RuntimeError("no encounter has a department")
    return row["department"]


def check_same(experiment, results):
    answers = {name: result["answer"] for name, result in results.items()}
    first = next(iter(answers.values()))
    different = [name for name, answer in answers.items() if answer != first]
    if different:
        raise RuntimeError(f"{experiment}: variants {different} changed the answer: {answers}")


def run(spark, tables, *, repeats=3, department=None, output_dir=None):
    started = time.monotonic()
    encounters, labs, vitals = (tables[name].cache() for name in TABLES)
    rows = {name: frame.count() for name, frame in zip(TABLES, (encounters, labs, vitals))}
    department = department or busiest_department(encounters)
    plans = {}
    broadcast = {}
    # With the default threshold Spark decides by itself; for the other two it is off,
    # so the hint (not the size estimate) is what makes the difference.
    broadcast["automatic"], plans["broadcast-automatic"] = measure(
        lambda: labs_per_department(labs, encounters), repeats)
    order = {}
    with spark_conf(spark, BROADCAST_OFF):
        for name, hinted in (("sort_merge", False), ("broadcast", True)):
            broadcast[name], plans[f"broadcast-{name}"] = measure(
                lambda hinted=hinted: labs_per_department(labs, encounters, broadcast=hinted), repeats)
        for name, build in ORDER_VARIANTS.items():
            def totals(build=build):
                return build(labs, vitals, encounters, department)[1]

            order[name], plans[f"order-{name}"] = measure(totals, repeats)
            order[name]["first_join_rows"] = build(labs, vitals, encounters, department)[0].count()
    check_same("broadcast", broadcast)
    check_same("join_order", order)
    report = dict(job=JOB, status="PASS", rows=rows, repeats=repeats, department=department,
                  broadcast=broadcast, join_order=order,
                  broadcast_speedup=round(broadcast["sort_merge"]["best_seconds"]
                                          / max(broadcast["broadcast"]["best_seconds"], 1e-3), 2),
                  duration_seconds=round(time.monotonic() - started, 3))
    if output_dir:
        write_outputs(report, plans, Path(output_dir))
    return report


def write_outputs(report, plans, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, plan in plans.items():
        (output_dir/f"join-{name}-plan.txt").write_text(plan)
    (output_dir/"join-strategies.json").write_text(json.dumps(report, indent=2, default=str) + "\n")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--parquet-dir", help="read generator Parquet here instead of iceberg.silver")
    parser.add_argument("--department", help="department of the join-order experiment (default: busiest)")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output-dir", help="write join-strategies.json and the plans here")
    args = parser.parse_args(argv)
    if not 1 <= args.repeats <= 10:
        parser.error("repeats must be 1..10")
    return args


def local_session(app_name):
    """Plain local Spark for --parquet-dir runs (no Iceberg catalog needed)."""
    from pyspark.sql import SparkSession

    return (SparkSession.builder.master("local[*]").appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.ui.enabled", "false").getOrCreate())


def main(argv=None):
    args = parse_args(argv)
    if args.parquet_dir:
        spark = local_session("hospital-lake-join-strategies")
    else:
        from spark.common.config import SparkConfig
        from spark.common.iceberg import create_spark_session

        spark = create_spark_session("hospital-lake-join-strategies", SparkConfig.from_env())
    try:
        report = run(spark, load_tables(spark, args.parquet_dir), repeats=args.repeats,
                     department=args.department, output_dir=args.output_dir)
        summary = {key: report[key] for key in ("job", "status", "rows", "department", "broadcast_speedup")}
        for experiment in ("broadcast", "join_order"):
            summary[experiment] = {name: dict(result["plan"], best_seconds=result["best_seconds"])
                                   for name, result in report[experiment].items()}
        print(json.dumps(summary, default=str), flush=True)
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
