"""Stream of hospital stays: Kafka -> Bronze, Silver, quarantine (Iceberg) -> ClickHouse and MongoDB.

Every Kafka record gets one outcome:
  ACCEPTED   counted;
  LATE       counted on its own day, although newer days were already processed;
  DUPLICATE  the event was accepted before, not counted again;
  REJECTED   kept in quarantine with every reason and the original bytes, never counted.

    spark-submit spark/claims/stream.py
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from spark.claims import rules

LOG = logging.getLogger(__name__)
EVENT_TYPES = ("ADMISSION", "DISCHARGE")
LATE_DAYS = 2                      # partitions can lag a day behind each other; two days is late
TIDY_EVERY = 40                    # micro-batches between two tidyings, about five minutes
KEPT_SNAPSHOTS = 10
SUFFIX = os.environ.get("CLAIMS_SUFFIX", "")   # an ending names a copy for measurements, beside the real tables
if SUFFIX and not re.fullmatch(r"_[a-z0-9]+", SUFFIX):
    raise ValueError("CLAIMS_SUFFIX must look like _b1")
BRONZE, SILVER, QUARANTINE = (name + SUFFIX for name in (
    "iceberg.bronze.stay_events_raw", "iceberg.silver.stay_events", "iceberg.silver.stay_events_rejected"))
EVENTS = "stay_events" + SUFFIX    # ClickHouse table and MongoDB collection
COLUMNS = ("event_id", "event_type", "event_day", "outcome", "reasons", "stay_id", "hospital", "specialty", "urgent",
           "sex", "age", "admitted_on", "diagnosis", "diagnosis_group", "discharged_on", "stay_days",
           "procedure_code", "icu_days", "cost", "ending", "died")


@lru_cache
def _expressions():
    """What `classify` applies to every batch, built once: (parsed, fields, reasons)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    text = lambda *names: [StructField(name, StringType()) for name in names]
    envelope = StructType([*text("event_id", "event_type", "event_time", "source", "version"),
                           StructField("payload", StructType(text("stay_id", *rules.SOURCE)))])
    raw = F.col("value").cast("string")
    parsed = {"raw": raw, "_json": F.from_json(raw, "map<string,string>"), "_e": F.from_json(raw, envelope)}
    fields = ["topic", "partition", "offset", F.col("timestamp").alias("sent_at"), "value", "raw", "_json",
              *(F.col(f"_e.{n}").alias(n) for n in ("event_id", "event_type", "version", "source")),
              F.col("_e.payload").isNotNull().alias("_payload"),
              F.to_date(F.try_to_timestamp("_e.event_time")).alias("event_day"),
              *(F.col(f"_e.payload.{n}").alias(n) for n in ("stay_id", *rules.SOURCE))]

    def blank(name):
        return F.col(name).isNull() | (F.trim(name) == "")

    own_day = F.when(F.col("event_type") == "DISCHARGE", F.col("discharged_on")).otherwise(F.col("admitted_on"))
    envelope_reasons = F.filter(F.array(
        F.when(blank("event_id"), F.lit("MISSING_EVENT_ID")),
        F.when(F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_TYPES), F.lit("UNSUPPORTED_EVENT_TYPE")),
        F.when(F.col("version").isNull() | (F.col("version") != "1"), F.lit("UNSUPPORTED_VERSION")),
        F.when(F.col("event_day").isNull(), F.lit("INVALID_EVENT_TIME")),
        F.when(~F.col("_payload"), F.lit("MISSING_PAYLOAD")),
        F.when(F.col("_payload") & blank("stay_id"), F.lit("MISSING_STAY_ID"))), lambda r: r.isNotNull())
    reasons = (F.when(F.col("_json").isNull(), F.array(F.lit("INVALID_JSON")))
               .when(F.size(envelope_reasons) > 0, envelope_reasons)      # the payload means nothing then
               .when(F.size("reasons") > 0, F.col("reasons"))
               .when(own_day != F.col("event_day"), F.array(F.lit("EVENT_DAY_MISMATCH")))
               .otherwise(F.array().cast("array<string>")))
    return parsed, fields, reasons


def classify(records, accepted, newest: dt.date | None, extra=()):
    """Typed events with outcome and reasons. accepted: event ids already counted; newest: newest day counted;
    extra: further typed columns to keep."""
    from pyspark.sql import Window, functions as F

    parsed, fields, reasons = _expressions()
    frame = rules.typed(records.withColumns(parsed).select(*fields),
                        admission_only="NOT coalesce(event_type = 'DISCHARGE', false)")
    frame = frame.withColumn("reasons", reasons).withColumn("_good", F.size("reasons") == 0)
    known = accepted.select("event_id").distinct().withColumn("_known", F.lit(True))
    again = F.row_number().over(Window.partitionBy("event_id", "_good").orderBy("partition", "offset")) > 1
    late = (F.col("event_day") <= F.lit(newest - dt.timedelta(days=LATE_DAYS))) if newest else F.lit(False)
    return (frame.join(known, "event_id", "left").withColumn("outcome",
                F.when(~F.col("_good"), "REJECTED").when(F.col("_known") | again, "DUPLICATE")
                .when(late, "LATE").otherwise("ACCEPTED"))
            .select("topic", "partition", "offset", "sent_at", "value", "raw", "source", *COLUMNS, *extra))


def ensure_tables(spark):
    typed = ("event_id string, event_type string, event_day date, outcome string, reasons array<string>, "
             "stay_id string, hospital string, specialty string, urgent boolean, sex string, age int, "
             "admitted_on date, diagnosis string, diagnosis_group string, discharged_on date, stay_days int, "
             "procedure_code string, icu_days int, cost double, ending string, died boolean")
    kafka = "_kafka_partition int, _kafka_offset bigint, _kafka_timestamp timestamp"
    for layer in ("bronze", "silver"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{layer}")
    for table, columns, partition in ((BRONZE, "raw_payload binary", "days(_kafka_timestamp)"),
                                      (SILVER, typed, "days(event_day)"),
                                      (QUARANTINE, "event_id string, event_type string, stay_id string, "
                                                   "reasons array<string>, raw string", None)):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({columns}, {kafka}, _ingested_at timestamp) USING iceberg "
                  + (f"PARTITIONED BY ({partition}) " if partition else "")
                  + "TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit.enabled'='true', "
                    "'write.metadata.previous-versions-max'='20')")


def _append(rows, table, ranges, retried):
    """Append the rows. Only a batch that may have been written before a restart is compared with the table."""
    if not retried:
        rows.writeTo(table).append()
        return
    view = "_" + table.rsplit(".", 1)[1]
    rows.createOrReplaceTempView(view)
    reach = " OR ".join(f"(t._kafka_partition = {p} AND t._kafka_offset BETWEEN {low} AND {high})"
                        for p, low, high in ranges)
    names = ", ".join(rows.columns)
    rows.sparkSession.sql(
        f"INSERT INTO {table} ({names}) SELECT {names} FROM {view} s WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE "
        f"({reach}) AND t._kafka_partition = s._kafka_partition AND t._kafka_offset = s._kafka_offset)")


def _tidy(spark, newest, now=None):
    """Join the small files of the last days and forget table versions older than an hour: every batch adds both, and
    planning slows down with them. Runs beside the batches: they only append, which does not conflict with it."""
    started = time.monotonic()
    before = f"{(now or dt.datetime.now(dt.timezone.utc)) - dt.timedelta(hours=1):%Y-%m-%d %H:%M:%S}"
    places = {BRONZE: None, SILVER: f"event_day >= DATE '{newest - dt.timedelta(days=4)}'", QUARANTINE: None}
    for table, where in places.items():
        condition = f", where => \"{where}\"" if where else ""
        done = spark.sql(f"CALL iceberg.system.rewrite_data_files(table => '{table}'{condition}, "
                         "options => map('min-input-files', '20'))").first()
        spark.sql(f"CALL iceberg.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{before}', "
                  f"retain_last => {KEPT_SNAPSHOTS})")
        LOG.info("job=claims_stream tidy=%s files_before=%d files_after=%d", table, done[0], done[1])
    LOG.info("job=claims_stream tidy_seconds=%.1f", time.monotonic() - started)


def serving_row(row: dict, processed_at) -> dict:
    """A ClickHouse row: text columns cannot be null there."""
    text = ("event_id", "event_type", "stay_id", "hospital", "specialty", "sex", "diagnosis", "diagnosis_group",
            "procedure_code", "ending")
    result = {name: row[name] for name in COLUMNS if name != "discharged_on"}
    result.update({name: row[name] or "" for name in text})
    if row["outcome"] == "REJECTED":
        # values that failed the check may not fit the column types
        result.update({name: None for name in ("age", "stay_days", "icu_days", "cost", "urgent", "died")})
    for name in ("event_day", "admitted_on"):
        result[name] = row[name] and row[name].isoformat()
    return dict(result, kafka_partition=row["partition"], kafka_offset=row["offset"], sent_at=row["sent_at"],
                processed_at=processed_at)


def write_microbatch(records, batch_id, *, client, mongo=None, state=None):
    from pyspark.sql import functions as F

    started, state = time.monotonic(), {} if state is None else state
    spark = records.sparkSession
    records = records.select("topic", "partition", "offset", "timestamp", "value").persist()
    ranges = [tuple(r) for r in records.groupBy("partition").agg(F.min("offset"), F.max("offset")).collect()]
    if not ranges:
        records.unpersist()
        return
    retried = "newest" not in state                      # the first batch of a run can be one that failed half-way
    reach = " OR ".join(f"(_kafka_partition = {p} AND _kafka_offset >= {low})" for p, low, _ in ranges)
    # What this batch wrote before a retry is not "accepted before".
    earlier = spark.table(SILVER).where(f"NOT ({reach})")
    if retried:
        state["newest"] = earlier.agg(F.max("event_day")).first()[0]
    ids = records.select(F.get_json_object(F.col("value").cast("string"), "$.event_id").alias("event_id")).distinct()
    events = classify(records, earlier.join(F.broadcast(ids), "event_id", "left_semi"), state["newest"]).persist()
    planned = time.monotonic()
    try:
        rows = [r.asDict() for r in events.select("partition", "offset",
                F.date_format("sent_at", "yyyy-MM-dd HH:mm:ss.SSS").alias("sent_at"), *COLUMNS).collect()]
        judged = time.monotonic()
        counts = {name: sum(row["outcome"] == name for row in rows)
                  for name in ("ACCEPTED", "LATE", "DUPLICATE", "REJECTED")}
        kafka = (F.col("partition").alias("_kafka_partition"), F.col("offset").alias("_kafka_offset"),
                 F.col("sent_at").alias("_kafka_timestamp"), F.current_timestamp().alias("_ingested_at"))
        counted = events.where("outcome IN ('ACCEPTED', 'LATE')")
        work = [lambda: _append(events.select(F.col("value").alias("raw_payload"), *kafka), BRONZE, ranges, retried)]
        if counts["ACCEPTED"] + counts["LATE"]:
            work.append(lambda: _append(counted.select(*COLUMNS, *kafka), SILVER, ranges, retried))
            if mongo:
                work.append(lambda: _store_documents(counted, mongo, batch_id))
        if counts["REJECTED"]:
            work.append(lambda: _append(events.where("outcome = 'REJECTED'").select(
                "event_id", "event_type", "stay_id", "reasons", "raw", *kafka), QUARANTINE, ranges, retried))
        with ThreadPoolExecutor(len(work)) as pool:      # separate tables; any failure fails the batch
            for future in [pool.submit(task) for task in work]:
                future.result()
        stored = time.monotonic()
        now = dt.datetime.now(dt.timezone.utc)
        client.insert(EVENTS, (serving_row(row, now) for row in rows))
        days = [row["event_day"] for row in rows if row["outcome"] in ("ACCEPTED", "LATE")]
        state["newest"] = max([day for day in (state["newest"], *days) if day], default=None)
        LOG.info("job=claims_stream batch_id=%s received=%d accepted=%d late=%d duplicates=%d invalid=%d newest=%s "
                 "plan_seconds=%.1f judge_seconds=%.1f store_seconds=%.1f duration_seconds=%.1f", batch_id, len(rows),
                 counts["ACCEPTED"], counts["LATE"], counts["DUPLICATE"], counts["REJECTED"], state["newest"], planned - started,
                 judged - planned, stored - judged, time.monotonic() - started)
    finally:
        events.unpersist()
        records.unpersist()
    state["batches"] = state.get("batches", 0) + 1
    if state["batches"] % TIDY_EVERY == 0 and state["newest"] and not _running(state.get("tidying")):
        state["tidying"] = threading.Thread(target=_tidy_quietly, args=(spark, state["newest"]), daemon=True)
        state["tidying"].start()


def _running(thread):
    return thread is not None and thread.is_alive()


def _tidy_quietly(spark, newest):
    try:
        _tidy(spark, newest)
    except Exception:                                    # the data is complete; only its layout waits for the next time
        LOG.exception("job=claims_stream tidy=failed")


def _store_documents(events, config, batch_id):
    """The original documents for the lookup page. Iceberg is the source of truth, so an outage is only logged."""
    def write(rows):
        import json

        from spark.common import mongo

        client = mongo.connect(config)
        try:
            mongo.write_documents(client[config["database"]][EVENTS],
                                  (dict(json.loads(row["raw"]), _id=row["event_id"], stay_id=row["stay_id"],
                                        outcome=row["outcome"]) for row in rows))
        finally:
            client.close()

    try:
        events.select("event_id", "stay_id", "outcome", "raw").foreachPartition(write)
    except Exception:
        LOG.exception("job=claims_stream batch_id=%s mongo_write=failed; the events are in Iceberg", batch_id)


def main() -> int:
    import pyspark

    from spark.common import mongo as mongo_store
    from spark.common.clickhouse import ClickHouse
    from spark.common.iceberg import create_spark_session
    from spark.common.stream_metrics import StreamMetrics
    from spark.streaming.kafka_reader import kafka_connector_package, read_kafka_events

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    checkpoint = os.environ["CLAIMS_CHECKPOINT_LOCATION"]
    client, mongo = ClickHouse(), mongo_store.settings("writer")
    client.rows(f"SELECT event_id FROM hospital.{EVENTS} LIMIT 1")     # created by the administrator, not by the stream
    if mongo:
        connection = mongo_store.connect(mongo)
        try:
            connection[mongo["database"]][EVENTS].create_index("stay_id")
        finally:
            connection.close()
    spark = create_spark_session("ClaimsStream", extra_packages=(kafka_connector_package(pyspark.__version__),))
    spark.conf.set("spark.sql.shuffle.partitions", os.environ.get("STREAM_SHUFFLE_PARTITIONS", "4"))
    ensure_tables(spark)
    state: dict = {}
    servers, topic = os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ.get("CLAIMS_TOPIC", "hospital.stays")
    records = read_kafka_events(spark, bootstrap_servers=servers, topics=topic, starting_offsets="earliest")
    metrics = StreamMetrics(spark, servers, topic, int(os.environ.get("STREAM_METRICS_PORT", "8090")), queries=1)
    try:
        (records.writeStream.queryName("claims_stream")
         .foreachBatch(lambda frame, batch: write_microbatch(frame, batch, client=client, mongo=mongo, state=state))
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=os.environ.get("STREAM_TRIGGER", "5 seconds")).start())
        while not spark.streams.awaitAnyTermination(5):          # raises when the query failed
            metrics.refresh(spark)
    finally:
        metrics.close()
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
