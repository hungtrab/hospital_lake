"""Full historical recomputation of four Gold tables from validated Silver data.

Bed metrics (admissions, census, length of stay, bed use, ICU) count only the
visits that occupy a bed (BED_ENCOUNTER_TYPES); outpatient visits are a column
of their own. Daily tables use the hospital's calendar day (GOLD_TIMEZONE,
Asia/Ho_Chi_Minh by default), like the live Gold table, and cover only the
days that end before GOLD_AS_OF. Hourly tables keep UTC hours.

A period of more than GAP_DAYS days without a single record (no visit, lab result
or bed event in the whole hospital) means that no data was loaded for it, not that
the hospital was empty: its days are left out instead of being written as zeros,
and a visit still open when the records stop holds no bed after that day.

Bed capacity is either fixed (GOLD_BED_CAPACITIES, DEPARTMENT=beds) or scales
with the number of patients in Silver (GOLD_BEDS_PER_1000_PATIENTS,
DEPARTMENT=beds per 1,000 patients), so a generated dataset of any size is
measured against a hospital of matching size.
"""

import argparse
import logging
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


LOG = logging.getLogger(__name__)
TABLES = (
    "hospital_hourly_metrics",
    "department_daily_metrics",
    "lab_daily_metrics",
    "icu_occupancy",
)
DDL = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "create_gold_tables.sql"
COMMENTS = DDL.with_name("table_comments.sql")
LOCAL_TIMEZONE = "Asia/Ho_Chi_Minh"
GAP_DAYS = 7


def parse_as_of(value):
    """Return a UTC timestamp for a reproducible historical cutoff."""
    instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if instant.tzinfo is None:
        raise ValueError("--as-of must include a UTC offset")
    return instant.astimezone(timezone.utc).replace(tzinfo=None)


def parse_capacities(value):
    """Parse department=bed-count pairs; no capacity is inferred from events."""
    result = {}
    for item in value.split(","):
        if "=" not in item:
            raise ValueError("capacity must be DEPARTMENT=positive_integer")
        department, raw = (part.strip() for part in item.split("=", 1))
        if not re.fullmatch(r"[A-Z_]+", department) or not raw.isdecimal() or int(raw) < 1:
            raise ValueError("capacity must be DEPARTMENT=positive_integer")
        if department in result:
            raise ValueError(f"duplicate capacity for {department}")
        result[department] = int(raw)
    if "ICU" not in result:
        raise ValueError("ICU capacity is required")
    return result


def parse_beds_per_1000(value):
    """Parse DEPARTMENT=beds-per-1000-patients pairs (positive numbers)."""
    result = {}
    for item in value.split(","):
        department, _, raw = (part.strip() for part in item.partition("="))
        try:
            ratio = float(raw)
        except ValueError:
            ratio = 0.0
        if not re.fullmatch(r"[A-Z_]+", department) or not math.isfinite(ratio) or ratio <= 0:
            raise ValueError("beds per 1000 patients must be DEPARTMENT=positive_number")
        if department in result:
            raise ValueError(f"duplicate beds per 1000 patients for {department}")
        result[department] = ratio
    if "ICU" not in result:
        raise ValueError("ICU beds per 1000 patients are required")
    return result


def scaled_capacities(beds_per_1000, patients):
    """Beds per department for a hospital serving ``patients`` (at least one bed each)."""
    if patients < 1:
        raise ValueError("no patients in Silver to size the hospital")
    return {department: max(1, int(math.floor(ratio * patients / 1000 + 0.5)))
            for department, ratio in beds_per_1000.items()}


def _required(frame, name, columns):
    missing = sorted(set(columns) - set(frame.columns))
    if missing:
        raise ValueError(f"silver.{name} missing columns: {', '.join(missing)}")


def recording_gaps(active_days, until):
    """(last day with a record, next day with one) around each period longer than GAP_DAYS
    without records. ``until`` is the first day that is not reported: records can stop before it."""
    days = sorted(day for day in active_days if day < until) + [until]
    return [(day, following) for day, following in zip(days, days[1:])
            if (following - day).days - 1 > GAP_DAYS]


def without_fast_forward(encounters, labs):
    """Visits as the hospital's own clock saw them: a sped-up demo must not draw a false peak.

    Visits that arrived above real speed are left out, with their labs. A visit that arrived at real
    speed leaves after its simulated stay, whenever fast-forward sent its discharge.
    """
    from pyspark.sql import functions as F

    fast = encounters.where(F.col("sim_speed") > 1).select("encounter_id")
    if not fast.isEmpty() and "encounter_id" in labs.columns:
        labs = labs.join(fast, "encounter_id", "left_anti")
    stay = F.round(F.col("length_of_stay_hours") * 3600).cast("long")
    left = F.timestamp_seconds(F.unix_timestamp("admission_time") + stay)
    return (encounters.where(F.coalesce("sim_speed", F.lit(1)) <= 1)
            .withColumn("discharge_time", F.when(F.col("sim_speed").isNotNull() & stay.isNotNull(), left)
                        .otherwise(F.col("discharge_time")))), labs


def build_gold(spark, encounters, labs, bed_events, *, as_of, capacities, local_timezone=LOCAL_TIMEZONE):
    """Return Gold DataFrames; all hourly states are at the end of each UTC hour.

    ``as_of`` bounds open encounters and guarantees the same input yields the
    same output on a retry. Capacity is supplied independently of event counts.
    Daily rows use calendar days in ``local_timezone`` and stop at the last day
    that ends at or before ``as_of``.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from spark.common.normalization import BED_ENCOUNTER_TYPES

    cutoff = parse_as_of(as_of)
    if "ICU" not in capacities or any(value < 1 for value in capacities.values()):
        raise ValueError("positive ICU and department capacity values are required")
    if not re.fullmatch(r"[A-Za-z_]+(/[A-Za-z0-9_+-]+)*", local_timezone):
        raise ValueError("timezone must be a region name such as Asia/Ho_Chi_Minh")
    _required(encounters, "encounters", ("encounter_id", "patient_id", "encounter_type", "department",
                                        "admission_time", "discharge_time"))
    _required(labs, "lab_results", ("lab_result_id", "test_name", "is_abnormal", "measured_at"))
    _required(bed_events, "bed_events", ("event_id", "event_type", "event_time"))
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    end = F.to_timestamp(F.lit(cutoff.strftime("%Y-%m-%d %H:%M:%S")))
    if encounters.where(F.col("encounter_id").isNull() | F.col("patient_id").isNull()
                        | F.col("department").isNull() | F.col("admission_time").isNull()
                        | (F.col("discharge_time") < F.col("admission_time"))).limit(1).count():
        raise ValueError("invalid Silver encounter")
    if (encounters.groupBy("encounter_id").count().where("count > 1").limit(1).count()):
        raise ValueError("duplicate Silver encounter_id")
    if "sim_speed" in encounters.columns:
        encounters, labs = without_fast_forward(encounters, labs)
    observed_departments = {row.department for row in encounters.select("department").distinct().collect()}
    if observed_departments - capacities.keys():
        raise ValueError("missing capacity for " + ", ".join(sorted(observed_departments - capacities.keys())))
    encounters = encounters.where(F.col("admission_time") <= end)
    labs = labs.where(F.col("measured_at") <= end)
    bed_events = bed_events.where(F.col("event_time") <= end)
    visit_type = F.lower(F.trim("encounter_type"))
    outpatient = encounters.where(visit_type == "outpatient")
    # Census, admissions, stay and bed use: only visits that occupy a bed.
    encounters = encounters.where(visit_type.isin(*BED_ENCOUNTER_TYPES))

    def local(column):
        return F.from_utc_timestamp(column, local_timezone)

    local_end = local(end)

    def complete_days(frame):
        """Keep the local days that end at or before the cutoff."""
        return frame.where(F.unix_timestamp(F.date_add("date", 1)) <= F.unix_timestamp(local_end))

    # Days with at least one record of any kind, to find the periods nothing was loaded for.
    recorded = None
    for frame, column in ((encounters, "admission_time"), (outpatient, "admission_time"),
                          (encounters.where(F.col("discharge_time") <= end), "discharge_time"),
                          (labs, "measured_at"), (bed_events, "event_time")):
        days = frame.select(F.to_date(local(column)).alias("date")).distinct()
        recorded = days if recorded is None else recorded.unionByName(days)
    until = spark.range(1).select(F.to_date(local_end).alias("day")).first()["day"]
    gaps = recording_gaps([row.date for row in recorded.where("date IS NOT NULL").distinct().collect()], until)
    if gaps:
        LOG.warning("job=silver_to_gold periods_without_records=%s", [(str(a), str(b)) for a, b in gaps])
    gap_days = spark.createDataFrame([(last + timedelta(days=1), following - timedelta(days=1))
                                      for last, following in gaps], "first date, last date")
    gap_days = F.broadcast(gap_days.select(F.explode(F.sequence("first", "last")).alias("date")))

    # An open visit is followed until the records stop for the first time after its admission.
    stops = [F.to_utc_timestamp(F.lit(str(last + timedelta(days=1))).cast("timestamp"), local_timezone)
             for last, _ in gaps]
    lost_at = (F.array_min(F.filter(F.array(*stops), lambda stop: stop > F.col("admission_time")))
               if stops else F.lit(None).cast("timestamp"))
    encounters = encounters.withColumn("lost_at", F.when(F.col("discharge_time").isNull(), lost_at))

    admissions = (encounters.withColumn("hour", F.date_trunc("hour", "admission_time"))
                  .groupBy("hour").agg(F.count("*").alias("admissions"),
                                       F.sum(F.when(F.col("department") == "ICU", 1).otherwise(0))
                                       .alias("icu_admissions")))
    discharges = (encounters.where(F.col("discharge_time") <= end)
                  .withColumn("hour", F.date_trunc("hour", "discharge_time"))
                  .groupBy("hour").agg(F.count("*").alias("discharges"),
                                       F.sum(F.when(F.col("department") == "ICU", 1).otherwise(0))
                                       .alias("icu_discharges")))
    lost = (encounters.where(F.col("lost_at") <= end)
            .withColumn("hour", F.date_trunc("hour", "lost_at"))
            .groupBy("hour").agg(F.count("*").alias("lost"),
                                 F.sum(F.when(F.col("department") == "ICU", 1).otherwise(0)).alias("icu_lost")))
    transfers = (bed_events.where(F.lower("event_type") == "transferred")
                 .withColumn("hour", F.date_trunc("hour", "event_time"))
                 .groupBy("hour").agg(F.count("*").alias("transfers")))
    abnormal = (labs.where(F.col("is_abnormal") == True)
                .withColumn("hour", F.date_trunc("hour", "measured_at"))
                .groupBy("hour").agg(F.count("*").alias("abnormal_lab_results")))

    first_hour = (encounters.select(F.min("admission_time").alias("first"))
                  .first()["first"])
    if first_hour is None:
        raise ValueError("no bed-occupying Silver encounters at or before --as-of")
    hours = spark.range(1).select(F.explode(F.sequence(
        F.date_trunc("hour", F.lit(first_hour)), F.date_trunc("hour", end),
        F.expr("INTERVAL 1 HOUR"))).alias("hour"))
    hourly = hours
    for frame in (admissions, discharges, lost, transfers, abnormal):
        hourly = hourly.join(frame, "hour", "left")
    hourly = hourly.fillna(0, subset=("admissions", "icu_admissions", "discharges",
                                      "icu_discharges", "lost", "icu_lost", "transfers",
                                      "abnormal_lab_results"))
    window = Window.orderBy("hour").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    hourly = (hourly.withColumn("current_patients",
                                F.sum(F.col("admissions") - F.col("discharges") - F.col("lost")).over(window))
              .withColumn("active_icu_patients",
                          F.sum(F.col("icu_admissions") - F.col("icu_discharges")
                                - F.col("icu_lost")).over(window))
              .withColumn("date", F.to_date(local("hour"))).join(gap_days, "date", "left_anti")
              .select("hour", "current_patients", "admissions", "discharges", "transfers",
                      "active_icu_patients", "abnormal_lab_results"))
    icu_total = capacities["ICU"]
    icu = hourly.select(F.col("hour").alias("timestamp"),
                        F.col("active_icu_patients").alias("occupied_beds"),
                        F.lit(icu_total).cast("long").alias("total_beds"),
                        (F.lit(icu_total) - F.col("active_icu_patients")).cast("long")
                        .alias("available_beds"),
                        (F.col("active_icu_patients") / F.lit(float(icu_total)))
                        .alias("occupancy_rate"))

    # Local wall-clock times: Vietnam has no daylight saving, so durations are kept.
    active = (encounters.withColumn("effective_end",
                                    F.least(F.coalesce("discharge_time", "lost_at", end), end))
              .where(F.col("effective_end") > F.col("admission_time"))
              .withColumn("start_local", local("admission_time"))
              .withColumn("end_local", local("effective_end"))
              .withColumn("date", F.explode(F.sequence(F.to_date("start_local"),
                                                       F.to_date("end_local"))))
              .withColumn("occupied_seconds", F.greatest(F.lit(0),
                          F.least(F.unix_timestamp("end_local"),
                                  F.unix_timestamp(F.date_add("date", 1)))
                          - F.greatest(F.unix_timestamp("start_local"),
                                       F.unix_timestamp("date"))))
              .where(F.col("occupied_seconds") > 0))
    occupied = (active.groupBy("date", "department")
                .agg(F.countDistinct("patient_id").alias("unique_patients"),
                     (F.sum("occupied_seconds") / 3600.0).alias("occupied_hours")))
    daily_admit = (encounters.withColumn("date", F.to_date(local("admission_time")))
                   .groupBy("date", "department").agg(F.count("*").alias("admissions")))
    daily_outpatient = (outpatient.withColumn("date", F.to_date(local("admission_time")))
                        .groupBy("date", "department").agg(F.count("*").alias("outpatient_visits")))
    daily_discharge = (encounters.where(F.col("discharge_time") <= end)
                       .withColumn("date", F.to_date(local("discharge_time")))
                       .withColumn("stay_hours", (F.unix_timestamp("discharge_time")
                                                  - F.unix_timestamp("admission_time")) / 3600.0)
                       .groupBy("date", "department")
                       .agg(F.count("*").alias("discharges"),
                            F.avg("stay_hours").alias("avg_length_of_stay_hours"),
                            F.stddev_samp("stay_hours").alias("stddev_length_of_stay_hours")))
    keys = complete_days(occupied.select("date", "department")
                         .unionByName(daily_admit.select("date", "department"))
                         .unionByName(daily_discharge.select("date", "department"))
                         .unionByName(daily_outpatient.select("date", "department")).distinct()
                         .join(gap_days, "date", "left_anti"))
    capacity_frame = spark.createDataFrame(
        [(department, count) for department, count in capacities.items()],
        "department string, capacity long")
    daily = (keys.join(occupied, ["date", "department"], "left")
             .join(daily_admit, ["date", "department"], "left")
             .join(daily_discharge, ["date", "department"], "left")
             .join(daily_outpatient, ["date", "department"], "left")
             # A few departments: broadcast them instead of shuffling the daily keys.
             .join(F.broadcast(capacity_frame), "department")
             .select("date", "department", F.coalesce("admissions", F.lit(0)).alias("admissions"),
                     F.coalesce("discharges", F.lit(0)).alias("discharges"),
                     F.coalesce("unique_patients", F.lit(0)).alias("unique_patients"),
                     "avg_length_of_stay_hours",
                     (F.coalesce("occupied_hours", F.lit(0.0)) / (F.col("capacity") * 24.0))
                     .alias("bed_utilization"), "stddev_length_of_stay_hours",
                     F.coalesce("outpatient_visits", F.lit(0)).alias("outpatient_visits")))
    lab_daily = (complete_days(labs.withColumn("date", F.to_date(local("measured_at"))))
                 .groupBy("date", "test_name")
                 .agg(F.count("*").alias("total_tests"),
                      F.sum(F.when(F.col("is_abnormal") == True, 1).otherwise(0))
                      .alias("abnormal_tests"))
                 .withColumn("abnormal_rate", F.col("abnormal_tests") / F.col("total_tests"))
                 .select("date", "test_name", "total_tests", "abnormal_tests", "abnormal_rate"))
    return {
        "hospital_hourly_metrics": hourly,
        "department_daily_metrics": daily,
        "lab_daily_metrics": lab_daily,
        "icu_occupancy": icu,
    }



def apply_comments(spark, catalog):
    """Set table and column descriptions; a Silver table that does not exist yet is skipped."""
    from pyspark.errors import AnalysisException

    text = "\n".join(line for line in COMMENTS.read_text(encoding="utf-8").splitlines()
                     if not line.lstrip().startswith("--"))
    applied = 0
    for statement in text.split(";\n"):
        statement = statement.strip().rstrip(";").replace("iceberg.", f"{catalog}.", 1)
        if not statement:
            continue
        try:
            spark.sql(statement)
            applied += 1
        except AnalysisException as exc:
            LOG.warning("job=silver_to_gold comment skipped: %s", str(exc).splitlines()[0])
    LOG.info("job=silver_to_gold comments_applied=%d", applied)

def parse_args(argv=None):
    """Command-line options (defaults from the GOLD_* environment), validated; no Spark needed."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--as-of", default=os.environ.get("GOLD_AS_OF"), required=False)
    parser.add_argument("--bed-capacities", default=os.environ.get("GOLD_BED_CAPACITIES"),
                        help="fixed beds, DEPARTMENT=beds; overrides --beds-per-1000-patients")
    parser.add_argument("--beds-per-1000-patients", default=os.environ.get("GOLD_BEDS_PER_1000_PATIENTS"),
                        help="beds that scale with the patients in Silver, DEPARTMENT=beds per 1000")
    parser.add_argument("--timezone", default=os.environ.get("GOLD_TIMEZONE") or LOCAL_TIMEZONE,
                        help="calendar of the daily tables")
    args = parser.parse_args(argv)
    if not args.as_of or not (args.bed_capacities or args.beds_per_1000_patients):
        parser.error("GOLD_AS_OF and GOLD_BEDS_PER_1000_PATIENTS (or GOLD_BED_CAPACITIES) are required")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args.catalog):
        parser.error("--catalog must be a simple SQL identifier")
    try:
        args.fixed = parse_capacities(args.bed_capacities) if args.bed_capacities else None
        args.ratios = None if args.fixed else parse_beds_per_1000(args.beds_per_1000_patients)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def run(spark, args):
    """Rebuild every Gold table from Silver in an existing session; returns the row counts."""
    from pyspark.sql import functions as F

    started = time.monotonic()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    silver = {name: spark.table(f"{args.catalog}.silver.{name}")
              for name in ("encounters", "lab_results", "bed_events")}
    inputs = {name: frame.count() for name, frame in silver.items()}
    if args.fixed:
        capacities = args.fixed
    else:
        patients = spark.table(f"{args.catalog}.silver.patients").count()
        capacities = scaled_capacities(args.ratios, patients)
        LOG.info("job=silver_to_gold patients=%d beds_per_1000=%s", patients, args.ratios)
    LOG.info("job=silver_to_gold bed_capacities=%s timezone=%s", capacities, args.timezone)
    gold = build_gold(spark, silver["encounters"], silver["lab_results"],
                      silver["bed_events"], as_of=args.as_of, capacities=capacities,
                      local_timezone=args.timezone)
    ddl = DDL.read_text(encoding="utf-8").replace("iceberg.gold.", f"{args.catalog}.gold.")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.catalog}.gold")
    for statement in ddl.split(";"):
        if statement.strip():
            spark.sql(statement.strip())
    # Tables created before a column was added get it here (additive, readers select by name).
    for name in TABLES:
        existing = set(spark.table(f"{args.catalog}.gold.{name}").columns)
        for field in gold[name].schema.fields:
            if field.name not in existing:
                spark.sql(f"ALTER TABLE {args.catalog}.gold.{name} ADD COLUMN {field.name} "
                          f"{field.dataType.simpleString()}")
    outputs = {}
    for name in TABLES:
        outputs[name] = gold[name].count()
        gold[name].writeTo(f"{args.catalog}.gold.{name}").overwrite(F.lit(True))
        LOG.info("job=silver_to_gold table=%s output_rows=%d as_of=%s", name, outputs[name], args.as_of)
    apply_comments(spark, args.catalog)
    duration = time.monotonic() - started
    LOG.info("job=silver_to_gold input_rows=%s invalid_rows=0 duplicate_rows=0 duration_seconds=%.2f",
             inputs, duration)
    return dict(job="silver_to_gold", as_of=args.as_of, input_rows=inputs, output_rows=outputs,
                duration_seconds=round(duration, 2))


def main(argv=None):
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # Same env-driven session as the Bronze/Silver jobs; spark-submit --conf values
    # (scripts/run_gold.py) are kept and match SparkConfig.from_env().
    spark = create_spark_session("hospital-lake-gold", SparkConfig.from_env())
    try:
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
