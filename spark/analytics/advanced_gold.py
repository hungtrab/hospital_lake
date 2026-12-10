"""Gold analytics that need pivot and a user-defined aggregate (UDAF).

Input: iceberg.silver.encounters. Output (full recompute, safe to rerun):

Only visits that occupy a bed (emergency, inpatient, ICU) are admissions.

* iceberg.gold.department_hourly_admissions: one row per department, one
  column per hour of day h00..h23 (hospital local time, UTC+7) built with
  DataFrame.pivot over an explicit value list, plus the total. The job unpivots
  the result again and checks it reproduces every admission.
* iceberg.gold.department_los_percentiles: per department, the median and 90th
  percentile of length of stay for discharged encounters computed by a pandas
  grouped-aggregate UDF, next to Spark's percentile_approx as a cross-check.

Consumers: the Advanced Analytics Grafana dashboard and
sql/trino/analytics_queries.sql.
"""
import argparse
import json
import logging
import time
from pathlib import Path

JOB = "advanced_gold"
HOURS = list(range(24))
HOUR_COLUMNS = [f"h{hour:02d}" for hour in HOURS]
LOCAL_TZ = "Asia/Ho_Chi_Minh"
DDL = Path(__file__).resolve().parents[2]/"sql/iceberg/create_analytics_tables.sql"
LOG = logging.getLogger(__name__)


def department_hourly_pivot(encounters):
    """Admissions per department and local hour of day, one column per hour."""
    from pyspark.sql import functions as F

    admitted = (encounters.where(F.col("department").isNotNull() & F.col("admission_time").isNotNull())
                .withColumn("admit_hour", F.hour(F.from_utc_timestamp("admission_time", LOCAL_TZ))))
    # The explicit value list saves Spark a pass to discover the distinct hours.
    pivoted = admitted.groupBy("department").pivot("admit_hour", HOURS).count().na.fill(0)
    for hour, name in zip(HOURS, HOUR_COLUMNS):
        pivoted = pivoted.withColumnRenamed(str(hour), name)
    total = sum((F.col(name) for name in HOUR_COLUMNS), F.lit(0))
    return pivoted.select("department", *[F.col(n).cast("bigint").alias(n) for n in HOUR_COLUMNS],
                          total.cast("bigint").alias("total"))


def unpivot_hours(pivoted):
    """Back to (department, hour, admissions) rows; used to validate the pivot."""
    from pyspark.sql import functions as F

    long = pivoted.unpivot(["department"], HOUR_COLUMNS, "hour_column", "admissions")
    return long.select("department", F.substring("hour_column", 2, 2).cast("int").alias("hour"), "admissions")


def percentile_udaf(quantile):
    """pandas grouped-aggregate UDF: exact linear-interpolated quantile of a group."""
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    if not 0 < quantile < 1:
        raise ValueError("quantile must be between 0 and 1")

    @pandas_udf("double")
    def exact_quantile(values: pd.Series) -> float:
        values = values.dropna()
        return float(values.quantile(quantile)) if len(values) else float("nan")

    return exact_quantile


def los_percentiles(encounters):
    """Median and p90 length of stay per department for discharged encounters."""
    from pyspark.sql import functions as F

    stays = encounters.where((F.col("status") == "discharged") & F.col("department").isNotNull()
                             & F.col("length_of_stay_hours").isNotNull() & (F.col("length_of_stay_hours") >= 0))
    hours = F.col("length_of_stay_hours")
    # Spark cannot mix a pandas grouped-agg UDF with built-in aggregates in one
    # agg(), so the two groupings are computed separately and joined.
    builtin = stays.groupBy("department").agg(F.count(F.lit(1)).alias("discharged_encounters"),
                                              F.avg(hours).alias("mean_los_hours"),
                                              F.percentile_approx(hours, 0.9, 10000).alias("p90_los_hours_approx"))
    exact = stays.groupBy("department").agg(percentile_udaf(0.5)(hours).alias("p50_los_hours"),
                                            percentile_udaf(0.9)(hours).alias("p90_los_hours"))
    return builtin.join(exact, "department").select(
        "department", "discharged_encounters", "mean_los_hours", "p50_los_hours", "p90_los_hours",
        "p90_los_hours_approx")


def check_pivot(pivoted, admitted_rows):
    from pyspark.sql import functions as F

    long_total = unpivot_hours(pivoted).agg(F.sum("admissions")).first()[0] or 0
    pivot_total = pivoted.agg(F.sum("total")).first()[0] or 0
    if not long_total == pivot_total == admitted_rows:
        raise RuntimeError(f"pivot lost rows: admitted={admitted_rows}, pivot={pivot_total}, unpivot={long_total}")
    return pivot_total


def checked_departments(rows, min_rows=100):
    return sum(row["discharged_encounters"] >= min_rows for row in rows)


def check_percentiles(rows, tolerance, min_rows=100):
    """Exact (UDAF) and approximate p90 must agree within a relative tolerance.

    percentile_approx returns an observed value while the UDAF interpolates, so in
    a small group they legitimately differ by up to one gap between neighbouring
    stays. Only groups with at least min_rows stays are held to the tolerance.
    """
    worst = 0.0
    for row in rows:
        if row["discharged_encounters"] < min_rows:
            continue
        exact, approx = row["p90_los_hours"], row["p90_los_hours_approx"]
        worst = max(worst, abs(exact - approx) / max(abs(exact), 1.0))
    if worst > tolerance:
        raise RuntimeError(f"UDAF p90 and percentile_approx differ by {worst:.3%} (> {tolerance:.0%})")
    return round(worst, 6)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tolerance", type=float, default=0.05,
                        help="max relative gap between UDAF p90 and percentile_approx")
    args = parser.parse_args(argv)
    if not 0 < args.tolerance < 1:
        parser.error("tolerance must be between 0 and 1")
    return args


def run(spark, tolerance=0.05):
    from pyspark.sql import functions as F

    started = time.monotonic()
    for statement in DDL.read_text().split(";"):
        if statement.strip():
            spark.sql(statement)
    from spark.common.normalization import BED_ENCOUNTER_TYPES

    # Admissions and stays are visits that occupy a bed, as in silver_to_gold.
    encounters = (spark.table("iceberg.silver.encounters")
                  .where(F.lower(F.trim("encounter_type")).isin(*BED_ENCOUNTER_TYPES)).cache())
    admitted_rows = encounters.where(F.col("department").isNotNull() & F.col("admission_time").isNotNull()).count()
    computed_at = F.current_timestamp()
    pivoted = department_hourly_pivot(encounters).cache()
    admissions = check_pivot(pivoted, admitted_rows)
    percentiles = los_percentiles(encounters).cache()
    collected = percentiles.collect()
    gap = check_percentiles(collected, tolerance)
    pivoted.withColumn("computed_at", computed_at).writeTo(
        "iceberg.gold.department_hourly_admissions").overwrite(F.lit(True))
    percentiles.withColumn("computed_at", computed_at).writeTo(
        "iceberg.gold.department_los_percentiles").overwrite(F.lit(True))
    return dict(job=JOB, status="PASS", admissions=admissions, departments=pivoted.count(),
                percentile_departments=len(collected), tolerance_checked_departments=checked_departments(collected),
                max_p90_relative_gap=gap,
                duration_seconds=round(time.monotonic() - started, 3))


def main(argv=None):
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = create_spark_session("hospital-lake-advanced-gold", SparkConfig.from_env())
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        report = run(spark, args.tolerance)
        print(json.dumps(report, sort_keys=True), flush=True)
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
