"""Time series of admissions with window functions: rolling 7-day load, day and week change, readmissions.

Read-only. Input is iceberg.silver.encounters or, with --parquet-dir, the
encounters.parquet written by generators/batch_generator (its department
spellings are repaired with the Silver rule first). Nothing is written to the
lakehouse; the report goes to stdout and, with --output-dir, to
admission-trends.json next to a CSV of the daily series.

Admissions are visits that occupy a bed (emergency, inpatient, ICU), as in
silver_to_gold and advanced_gold, counted per department and hospital local
date (UTC+7). The steps are:

1. daily counts per department;
2. a calendar spine (F.sequence + explode) from the first to the last date, so
   days without admissions count as 0 and the windows below look back over
   calendar days, not over rows;
3. windows partitioned by department and ordered by date: 7-day rolling sum and
   mean (rowsBetween(-6, 0)), change against the day before (lag 1) and the
   same weekday a week earlier (lag 7), running total, and the busiest day
   (row_number over admissions);
4. readmissions within N days: per patient, ordered by admission time, lag
   gives the discharge of the previous admission, and an admission that starts
   within N days of it is a readmission, attributed to the department of the
   new admission. Outpatient visits are neither counted nor used as the
   previous stay; overlapping stays (negative gap) are not readmissions.

Checks: the calendar must not add or lose admissions, and the last running
total of each department must equal its admissions.
"""
import argparse
import csv
import json
import logging
import time
from pathlib import Path

JOB = "admission_trends"
LOCAL_TZ = "Asia/Ho_Chi_Minh"
ROLLING_DAYS = 7
LOG = logging.getLogger(__name__)


def admissions(encounters, repair_departments=False):
    """Bed-occupying visits with a department and admission time, plus the local admission date."""
    from pyspark.sql import functions as F

    from spark.common.normalization import BED_ENCOUNTER_TYPES, canonical_department

    frame = encounters
    if repair_departments:
        frame = frame.withColumn("department", canonical_department(F.col("department")))
    return (frame.where(F.lower(F.trim("encounter_type")).isin(*BED_ENCOUNTER_TYPES)
                        & F.col("department").isNotNull() & F.col("admission_time").isNotNull())
            .withColumn("admit_date", F.to_date(F.from_utc_timestamp("admission_time", LOCAL_TZ))))


def daily_counts(admitted):
    from pyspark.sql import functions as F

    return admitted.groupBy("department", "admit_date").agg(F.count(F.lit(1)).alias("admissions"))


def fill_calendar(daily):
    """Every (department, date) from the first to the last date overall, 0 where nothing happened."""
    from pyspark.sql import functions as F

    bounds = daily.agg(F.min("admit_date").alias("first"), F.max("admit_date").alias("last"))
    calendar = bounds.select(F.explode(F.sequence("first", "last")).alias("admit_date"))
    departments = daily.select("department").distinct()
    return (departments.crossJoin(calendar)
            .join(daily, ["department", "admit_date"], "left")
            .select("department", "admit_date", F.coalesce("admissions", F.lit(0)).cast("bigint")
                    .alias("admissions")))


def with_trends(filled, rolling_days=ROLLING_DAYS):
    """Rolling sum/mean, day and week change, running total and the rank of each day by load."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    by_date = Window.partitionBy("department").orderBy("admit_date")
    rolling = by_date.rowsBetween(-(rolling_days - 1), Window.currentRow)
    running = by_date.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    by_load = Window.partitionBy("department").orderBy(F.desc("admissions"), "admit_date")
    return (filled
            .withColumn("rolling_sum", F.sum("admissions").over(rolling))
            .withColumn("rolling_days", F.count(F.lit(1)).over(rolling))
            .withColumn("rolling_mean", F.round(F.col("rolling_sum") / F.col("rolling_days"), 3))
            .withColumn("day_change", F.col("admissions") - F.lag("admissions", 1).over(by_date))
            .withColumn("week_change", F.col("admissions") - F.lag("admissions", 7).over(by_date))
            .withColumn("running_total", F.sum("admissions").over(running))
            .withColumn("load_rank", F.row_number().over(by_load)))


def readmissions(admitted, within_days=30):
    """Per department: admissions, and those starting within `within_days` of the patient's previous discharge."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    per_patient = Window.partitionBy("patient_id").orderBy("admission_time", "encounter_id")
    gap_seconds = (F.col("admission_time").cast("long")
                   - F.lag("discharge_time").over(per_patient).cast("long"))
    flagged = admitted.withColumn(
        "readmission", (gap_seconds >= 0) & (gap_seconds <= within_days * 86400))
    return (flagged.groupBy("department")
            .agg(F.count(F.lit(1)).alias("admissions"),
                 F.sum(F.coalesce(F.col("readmission").cast("int"), F.lit(0))).alias("readmissions"))
            .withColumn("readmission_rate", F.round(F.col("readmissions") / F.col("admissions"), 4)))


def check_series(trend_rows, admitted_rows):
    """The calendar adds only zero days, and each running total ends at the department's admissions."""
    total = sum(row["admissions"] for row in trend_rows)
    if total != admitted_rows:
        raise RuntimeError(f"calendar changed the admissions: {admitted_rows} admitted, {total} in the series")
    last = {}
    sums = {}
    for row in trend_rows:
        department = row["department"]
        sums[department] = sums.get(department, 0) + row["admissions"]
        if department not in last or row["admit_date"] > last[department]["admit_date"]:
            last[department] = row
    wrong = sorted(d for d, row in last.items() if row["running_total"] != sums[d])
    if wrong:
        raise RuntimeError(f"running total does not end at the admissions for {wrong}")
    return total


def summarise(trend_rows, readmission_rows):
    """Per department: days, admissions, mean per day, busiest day, peak 7-day load, readmission rate."""
    readmitted = {row["department"]: row for row in readmission_rows}
    summary = {}
    for row in trend_rows:
        item = summary.setdefault(row["department"], dict(days=0, admissions=0, peak_rolling_sum=-1))
        item["days"] += 1
        item["admissions"] += row["admissions"]
        if row["load_rank"] == 1:
            item.update(busiest_day=str(row["admit_date"]), busiest_day_admissions=row["admissions"])
        if row["rolling_sum"] > item["peak_rolling_sum"]:
            item.update(peak_rolling_sum=row["rolling_sum"], peak_rolling_end=str(row["admit_date"]))
    for department, item in summary.items():
        item["mean_per_day"] = round(item["admissions"] / item["days"], 3)
        extra = readmitted.get(department)
        item["readmission_rate"] = extra["readmission_rate"] if extra else None
    return dict(sorted(summary.items()))


TREND_COLUMNS = ("department", "admit_date", "admissions", "rolling_sum", "rolling_mean", "day_change",
                 "week_change", "running_total", "load_rank")


def write_outputs(report, trend_rows, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)
    with (output_dir/"admission-trends-daily.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(TREND_COLUMNS)
        for row in sorted(trend_rows, key=lambda r: (r["department"], r["admit_date"])):
            writer.writerow([row[column] for column in TREND_COLUMNS])
    (output_dir/"admission-trends.json").write_text(json.dumps(report, indent=2, default=str) + "\n")


def run(spark, encounters, *, repair_departments=False, within_days=30, output_dir=None):
    started = time.monotonic()
    admitted = admissions(encounters, repair_departments).cache()
    admitted_rows = admitted.count()
    if not admitted_rows:
        raise RuntimeError("no bed-occupying admission with a department and an admission time")
    trends = with_trends(fill_calendar(daily_counts(admitted)))
    trend_rows = [row.asDict() for row in trends.collect()]
    total = check_series(trend_rows, admitted_rows)
    readmission_rows = [row.asDict() for row in readmissions(admitted, within_days).collect()]
    readmitted = sum(row["readmissions"] for row in readmission_rows)
    dates = sorted({row["admit_date"] for row in trend_rows})
    report = dict(job=JOB, status="PASS", admissions=total, departments=len({r["department"] for r in trend_rows}),
                  first_date=str(dates[0]), last_date=str(dates[-1]), calendar_days=len(dates),
                  rolling_days=ROLLING_DAYS, readmission_window_days=within_days,
                  readmissions=readmitted, readmission_rate=round(readmitted / total, 4),
                  per_department=summarise(trend_rows, readmission_rows),
                  duration_seconds=round(time.monotonic() - started, 3))
    if output_dir:
        write_outputs(report, trend_rows, Path(output_dir))
    return report


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--parquet-dir", help="read encounters.parquet here instead of iceberg.silver.encounters")
    parser.add_argument("--readmission-days", type=int, default=30)
    parser.add_argument("--output-dir", help="write admission-trends.json and the daily CSV here")
    args = parser.parse_args(argv)
    if not 1 <= args.readmission_days <= 365:
        parser.error("readmission-days must be 1..365")
    return args


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.parquet_dir:
        from spark.analytics.join_strategies import local_session

        spark = local_session("hospital-lake-admission-trends")
        encounters = spark.read.parquet(str(Path(args.parquet_dir)/"encounters.parquet"))
    else:
        from spark.common.config import SparkConfig
        from spark.common.iceberg import create_spark_session

        spark = create_spark_session("hospital-lake-admission-trends", SparkConfig.from_env())
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        encounters = spark.table("iceberg.silver.encounters")
    try:
        report = run(spark, encounters, repair_departments=bool(args.parquet_dir),
                     within_days=args.readmission_days, output_dir=args.output_dir)
        print(json.dumps(report, default=str), flush=True)
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
