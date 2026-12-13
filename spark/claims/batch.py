"""Published hospital stays: landing -> Bronze -> Silver -> Gold, and the events the stream replays.

    spark-submit spark/claims/batch.py --split 2026-04-01

Safe to run again: every table is replaced by one commit. Admissions before the split are history; what
happens from the split on reaches the platform only through the stream, so a stay still open on that day
has no discharge here.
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

from spark.claims import rules

LOG = logging.getLogger(__name__)
FIRST_DAY = dt.date(2025, 1, 1)
SPLIT = dt.date(2026, 4, 1)
LAST_REPLAYED = dt.date(2026, 6, 30)
LONG_STAY = 3
REPLAY = "s3a://warehouse/claims/_replay/events"
AT_DISCHARGE = ("discharged_on", "stay_days", "other_diagnoses", "procedure_code", "icu_days", "cost", "icu_cost",
                "ending", "died")
STAY_COLUMNS = ("stay_id", "hospital", "specialty", "urgent", "sex", "age", "admitted_on", "diagnosis",
                "diagnosis_group", "requested_procedure", *AT_DISCHARGE)
TABLES = dict(bronze="iceberg.bronze.claims_raw", stays="iceberg.silver.stays",
              rejected="iceberg.silver.stays_rejected", daily="iceberg.gold.stays_daily",
              monthly="iceberg.gold.stays_monthly", diagnosis="iceberg.gold.stays_by_diagnosis",
              procedure="iceberg.gold.stays_by_procedure", hospital="iceberg.gold.stays_by_hospital",
              quality="iceberg.gold.claims_quality",
              names="iceberg.gold.code_names")


def _with_id(raw):
    from pyspark.sql import functions as F

    return raw.withColumn("stay_id", F.concat_ws("-", F.regexp_replace("_source_file", r"\.dbc$", ""), "_source_row"))


def _raw_json():
    from pyspark.sql import functions as F

    return F.to_json(F.struct(*rules.SOURCE))


def silver(raw, split):
    """(usable stays admitted before the split, every rejected row with its reasons and raw text)."""
    from pyspark.sql import functions as F

    rows = rules.typed(_with_id(raw))
    rejected = rows.where(F.size("reasons") > 0).select(
        "stay_id", "reasons", _raw_json().alias("raw"), "_source_file")
    stays = rows.where((F.size("reasons") == 0) & (F.col("admitted_on") < F.lit(split)))
    known = F.col("discharged_on") < F.lit(split)
    closed = F.when(known, F.struct(*AT_DISCHARGE))
    stays = stays.withColumn("_closed", closed).select(
        *(c for c in STAY_COLUMNS if c not in AT_DISCHARGE), *(F.col(f"_closed.{c}").alias(c) for c in AT_DISCHARGE))
    return stays, rejected


def daily(stays, first, stop):
    """Per day and specialty: admissions, discharges, deaths, and people in hospital at the end of the day."""
    from pyspark.sql import Window, functions as F

    def moves(day, kind):
        return stays.where(F.col(day).isNotNull()).select(
            F.greatest(F.col(day), F.date_sub(F.lit(first), 1)).alias("day"), "specialty",
            F.lit(1 if kind == "in" else 0).alias("admissions"),
            (F.col("urgent").cast("int") if kind == "in" else F.lit(0)).alias("urgent"),
            F.lit(0 if kind == "in" else 1).alias("discharges"),
            (F.lit(0) if kind == "in" else F.col("died").cast("int")).alias("deaths"))

    counts = ("admissions", "urgent", "discharges", "deaths")
    days = stays.sparkSession.sql(f"SELECT explode(sequence(date_sub(DATE'{first}', 1), date_sub(DATE'{stop}', 1))) AS day")
    grid = days.crossJoin(stays.select("specialty").distinct())
    moved = moves("admitted_on", "in").unionAll(moves("discharged_on", "out")).groupBy("day", "specialty").agg(
        *(F.sum(name).alias(name) for name in counts))
    running = Window.partitionBy("specialty").orderBy("day").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (grid.join(moved, ["day", "specialty"], "left").fillna(0, list(counts))
            .withColumn("in_hospital", F.sum(F.col("admissions") - F.col("discharges")).over(running))
            .where(F.col("day") >= F.lit(first)))


def ended(stays, first, stop):
    from pyspark.sql import functions as F

    return stays.where((F.col("discharged_on") >= F.lit(first)) & (F.col("discharged_on") < F.lit(stop)))


def by_group(stays, keys, first, stop):
    """Figures of the stays that ended in the period."""
    from pyspark.sql import functions as F

    return ended(stays, first, stop).groupBy(*keys).agg(
        F.count("*").alias("stays"), F.sum("stay_days").alias("stay_days"),
        F.sum((F.col("stay_days") > LONG_STAY).cast("int")).alias("long_stays"),
        F.sum(F.col("died").cast("int")).alias("deaths"), F.sum(F.col("urgent").cast("int")).alias("urgent"),
        F.sum((F.col("icu_days") > 0).cast("int")).alias("icu_stays"), F.sum("icu_days").alias("icu_days"),
        F.round(F.sum("cost"), 2).alias("cost"))


def replay(raw, split, last):
    """One row per event from the split on: day, event_type, stay_id and the payload as published text.

    Rows with errors of the source stay in: the stream has to find them.
    """
    from pyspark.sql import functions as F

    rows = rules.typed(_with_id(raw)).where(~F.array_contains("reasons", "LONG_STAY_CONTINUATION")
                                            & (F.col("admitted_on") <= F.lit(last)))

    def events(kind, day, columns):
        return rows.where(F.col(day).between(F.lit(split), F.lit(last))).select(
            F.col(day).alias("day"), F.lit(kind).alias("event_type"), "stay_id",
            F.to_json(F.struct("stay_id", *columns)).alias("payload"))

    return events("ADMISSION", "admitted_on", rules.AT_ADMISSION).unionAll(
        events("DISCHARGE", "discharged_on", rules.SOURCE))


def source_quality(raw):
    """Rows per source file and reason; the reason ALL counts every row."""
    from pyspark.sql import functions as F

    rows = rules.typed(_with_id(raw)).select("_source_file", F.explode(
        F.concat(F.array(F.lit("ALL")), "reasons")).alias("reason"))
    return rows.groupBy(F.col("_source_file").alias("source_file"), "reason").agg(F.count("*").alias("rows"))


def age_band(column="age"):
    from pyspark.sql import functions as F

    result = F.lit("80+")
    for low, high in ((60, 79), (40, 59), (20, 39), (0, 19)):
        result = F.when(F.col(column) <= high, F.lit(f"{low}-{high}")).otherwise(result)
    return result


def save(spark, frame, name, order=None, *, suffix=""):
    """Replace the table in one commit; returns its rows. A suffix names a copy to look at first."""
    started, table = time.monotonic(), TABLES[name] + suffix
    frame = frame.orderBy(*order) if order else frame
    frame.writeTo(table).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    rows = spark.table(table).count()
    LOG.info("job=claims_batch table=%s output_rows=%d duration=%.1f", table, rows, time.monotonic() - started)
    return rows


def gold(spark, stays, split, *, suffix="", offsets=None):
    """The Gold tables of everything before the split. offsets: last Kafka record of the stream among the stays."""
    from pyspark.sql import functions as F

    month = stays.withColumn("month", F.trunc("discharged_on", "month"))
    banded = stays.withColumn("age_band", age_band())
    for name, frame, keys in (("monthly", month, ["month", "specialty"]),
                              ("diagnosis", banded, ["diagnosis_group", "age_band", "sex"]),
                              ("procedure", stays, ["procedure_code"]), ("hospital", stays, ["hospital"])):
        save(spark, by_group(frame, keys, FIRST_DAY, split), name, keys, suffix=suffix)
    read = F.create_map(*(F.lit(v).cast(kind) for pair in offsets.items() for v, kind in zip(pair, ("int", "bigint")))
                        ) if offsets else F.lit(None)
    save(spark, daily(stays, FIRST_DAY, split).withColumn("stream_offsets", read.cast("map<int,bigint>")), "daily",
         ["day", "specialty"], suffix=suffix)            # last: the website adds the stream to this one


def run(spark, landing: str, target: str, split, last, *, files="", suffix="", replayed=True) -> dict:
    from pyspark.sql import functions as F

    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{layer}")
    result = {"bronze": save(spark, spark.read.parquet(f"{landing.rstrip('/')}/{files}").withColumn("_ingested_at", F.current_timestamp())
                             .withColumn("_schema_version", F.lit(1)), "bronze", suffix=suffix)}
    raw = spark.table(TABLES["bronze"] + suffix)
    stays, rejected = silver(raw, split)
    result["stays"] = save(spark, stays, "stays", suffix=suffix)
    result["rejected"] = save(spark, rejected, "rejected", suffix=suffix)
    stays = spark.table(TABLES["stays"] + suffix)
    result["open_at_split"] = stays.where("discharged_on IS NULL").count()
    gold(spark, stays, split, suffix=suffix)
    save(spark, source_quality(raw), "quality", ["source_file", "reason"], suffix=suffix)
    save(spark, spark.read.parquet(landing.rstrip("/").rsplit("/", 1)[0] + "/names.parquet"), "names", ["kind", "code"],
         suffix=suffix)
    if not replayed:                                     # a measurement of the batch layer alone
        return result
    (replay(raw, split, last).repartition(8, "day").sortWithinPartitions("day", "event_type", F.xxhash64("stay_id"))
     .write.mode("overwrite").partitionBy("day").option("compression", "zstd").parquet(target))
    result["replayed_events"] = spark.read.parquet(target).count()
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", default="s3a://warehouse/claims/_landing/rd")
    parser.add_argument("--replay", default=REPLAY)
    parser.add_argument("--split", type=dt.date.fromisoformat, default=SPLIT)
    parser.add_argument("--last", type=dt.date.fromisoformat, default=LAST_REPLAYED)
    parser.add_argument("--files", default="", help="only these files of the landing folder, e.g. SP-2025-*.parquet")
    parser.add_argument("--no-replay", action="store_true", help="measurements: skip the events of the stream")
    parser.add_argument("--suffix", default="", help="write to tables with this ending, beside the real ones")
    args = parser.parse_args(argv)
    if (args.suffix or args.files) and (args.replay == REPLAY or not args.suffix):
        parser.error("a copy needs --suffix and its own --replay folder")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("claims-batch")
    try:
        started = time.monotonic()
        summary = run(spark, args.landing, args.replay, args.split, args.last, files=args.files,
                      suffix=args.suffix, replayed=not args.no_replay)
        print(json.dumps(dict(job="claims_batch", **summary, seconds=round(time.monotonic() - started, 1))), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
