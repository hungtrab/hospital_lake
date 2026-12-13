"""Batch recompute that takes the finished days of the stream into the history.

    spark-submit spark/claims/fold.py [--keep-days 7] [--suffix _check]

Starts from the raw Bronze tables every time (the published files and every Kafka record), applies the batch rules and
replaces Silver `stays` and the Gold tables. Days before the new split belong to batch afterwards, the newest days stay
with the stream. `gold.stays_daily` carries, in the same commit, how far the stream was read (`stream_offsets`): the
website counts an event of a folded day only if it came after that. Safe to run again; a failed run changes nothing that
the website adds up, because `stays_daily` is written last.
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

from spark.claims import batch, stream

LOG = logging.getLogger(__name__)
KEEP_DAYS = 7
AT_ADMISSION = tuple(name for name in batch.STAY_COLUMNS if name not in ("stay_id", *batch.AT_DISCHARGE))


def accepted(bronze):
    """The valid events among the raw records, each once. Judged again from the bytes, not copied from the stream."""
    from pyspark.sql import functions as F

    records = bronze.select(F.lit("").alias("topic"), F.col("_kafka_partition").alias("partition"),
                            F.col("_kafka_offset").alias("offset"), F.col("_kafka_timestamp").alias("timestamp"),
                            F.col("raw_payload").alias("value"))
    nothing = bronze.sparkSession.createDataFrame([], "event_id string")
    missing = [name for name in batch.STAY_COLUMNS if name not in stream.COLUMNS]
    return stream.classify(records, nothing, None, extra=missing).where("outcome = 'ACCEPTED'")


def merge(history, events, split):
    """The stays of the history and of the stream's days before the split. One open in the history can be closed here."""
    from pyspark.sql import functions as F

    events = events.where(F.col("event_day") < F.lit(split))
    arrivals = events.where("event_type = 'ADMISSION'").select(
        "stay_id", *AT_ADMISSION, *(F.lit(None).cast(history.schema[name].dataType).alias(name) for name in batch.AT_DISCHARGE))
    leaving = events.where("event_type = 'DISCHARGE'").select(
        "stay_id", F.struct(*AT_ADMISSION).alias("_about"), F.struct(*batch.AT_DISCHARGE).alias("_end"))
    joined = history.unionByName(arrivals).join(leaving, "stay_id", "full")
    return joined.select(
        "stay_id", *(F.coalesce(F.col(name), F.col(f"_about.{name}")).alias(name) for name in AT_ADMISSION),
        *(F.when(F.col("_end").isNotNull(), F.col(f"_end.{name}")).otherwise(F.col(name)).alias(name)
          for name in batch.AT_DISCHARGE)).select(*batch.STAY_COLUMNS)


def offsets(bronze) -> dict[int, int]:
    """The last record read per Kafka partition. The stream writes them in order, so everything before it was read."""
    return {row[0]: row[1] for row in bronze.groupBy("_kafka_partition").agg({"_kafka_offset": "max"}).collect()}


def split_day(newest: dt.date | None, *, keep: int) -> dt.date:
    """First day that stays with the stream: its newest day is still running, `keep` finished ones stay before it."""
    return max(batch.SPLIT, newest - dt.timedelta(days=keep)) if newest else batch.SPLIT


def run(spark, *, keep: int, suffix: str) -> dict:
    from pyspark.sql import functions as F

    snapshot = spark.sql(f"SELECT snapshot_id FROM {stream.BRONZE}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    bronze = spark.read.option("snapshot-id", snapshot).table(stream.BRONZE)     # the stream goes on writing
    read = offsets(bronze)
    events = accepted(bronze).persist()
    split = split_day(events.agg(F.max("event_day")).first()[0], keep=keep)
    LOG.info("job=claims_fold split=%s offsets=%s", split, read)
    history, _ = batch.silver(spark.table(batch.TABLES["bronze"]), batch.SPLIT)
    rows = batch.save(spark, merge(history, events, split), "stays", suffix=suffix)
    stays = spark.table(batch.TABLES["stays"] + suffix)
    if rows != stays.select("stay_id").distinct().count():
        raise RuntimeError("a stay appears twice; Gold was not changed")
    batch.gold(spark, stays, split, suffix=suffix, offsets=read)
    counts = {row["event_type"].lower() + "s": row["count"] for row in
              events.where(F.col("event_day") < F.lit(split)).groupBy("event_type").count().collect()}
    return dict(split=str(split), stays=rows, offsets=read, folded=counts)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--keep-days", type=int, default=KEEP_DAYS, help="finished days that stay with the stream")
    parser.add_argument("--suffix", default="", help="write to tables with this ending, to compare before the real run")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("claims-fold")
    try:
        started = time.monotonic()
        summary = run(spark, keep=args.keep_days, suffix=args.suffix)
        print(json.dumps(dict(job="claims_fold", **summary, seconds=round(time.monotonic() - started, 1))), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
