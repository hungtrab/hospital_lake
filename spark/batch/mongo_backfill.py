"""Copy every accepted stream event from Iceberg to the MongoDB event store.

Input:  iceberg.silver.realtime_events (accepted events, one row per event_id)
        iceberg.bronze.stream_events_raw (original Kafka message: payload, coordinates)
Output: MongoDB <MONGO_DATABASE>.events, one document per event_id

The job is the repair path for the stream's MongoDB writes: it is safe to rerun,
because documents are upserted with $setOnInsert on _id = event_id. Run it after
MongoDB is first deployed, or after an outage of MongoDB.

    python -m spark.batch.mongo_backfill [--since 2026-12-01]
"""
from __future__ import annotations

import argparse
import json
import logging
import time

LOG = logging.getLogger("mongo_backfill")


def accepted_events(spark, since=None):
    """Accepted Silver events joined to the first Bronze copy of each event (payload, Kafka coordinates)."""
    from pyspark.sql import functions as F, Window
    events = spark.table("iceberg.silver.realtime_events")
    raw = spark.table("iceberg.bronze.stream_events_raw")
    if since:
        events = events.where(F.col("event_time") >= F.lit(since).cast("timestamp"))
        raw = raw.where(F.col("event_time") >= F.lit(since).cast("timestamp"))
    first = Window.partitionBy("_event_id").orderBy("_kafka_topic", "_kafka_partition", "_kafka_offset")
    message = F.col("raw_payload").cast("string")
    raw = (raw.where(F.col("_event_id").isNotNull())
           .withColumn("_rank", F.row_number().over(first)).where("_rank = 1")
           .select(F.col("_event_id").alias("event_id"),
                   F.get_json_object(message, "$.source").alias("source"),
                   F.col("_schema_version").alias("version"),
                   F.get_json_object(message, "$.payload").alias("payload"),
                   F.col("_kafka_topic").alias("topic"), F.col("_kafka_partition").alias("partition"),
                   F.col("_kafka_offset").alias("offset")))
    return events.join(raw, "event_id", "left")


def main(argv=None):
    from spark.common import mongo
    from spark.common.iceberg import create_spark_session
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", help="only events at or after this UTC date or timestamp")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = mongo.settings("writer")
    if not config:
        raise SystemExit("MONGO_URL is not set")
    started = time.monotonic()
    client = mongo.connect(config)
    try:
        collection = client[config["database"]][mongo.COLLECTION]
        mongo.ensure_indexes(collection)
        before = collection.estimated_document_count()
    finally:
        client.close()
    spark = create_spark_session("HospitalMongoBackfill")
    try:
        frame = accepted_events(spark, args.since)
        rows = frame.count()
        mongo.write_frame(frame, config)
    finally:
        spark.stop()
    client = mongo.connect(config)
    try:
        after = client[config["database"]][mongo.COLLECTION].estimated_document_count()
    finally:
        client.close()
    summary = dict(job="mongo_backfill", since=args.since, input_rows=rows, documents_before=before,
                   documents_after=after, new_documents=after - before,
                   duration_seconds=round(time.monotonic() - started, 1))
    LOG.info("job=mongo_backfill input_rows=%s new_documents=%s duration_seconds=%s",
             rows, after - before, summary["duration_seconds"])
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
