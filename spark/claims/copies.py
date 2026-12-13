"""Copies of the published stays, to measure the batch on more data than exists (benchmarks only).

    spark-submit spark/claims/copies.py --copies 10 --seed 1 --target s3a://warehouse/claims/_bench/b1

Copy 0 is the data as published. Copy k gets its own stay numbers (the source file is named ...-c<k>) and its
admission and discharge days move back by 1 to 28 days, chosen from k and the seed, so the copies are new stays in
the same months. Nothing else changes: every check of the batch meets the same values as in the real rows.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

LOG = logging.getLogger(__name__)
DATES = ("DT_INTER", "DT_SAIDA")


def shift(copy: int, seed: int) -> int:
    return 0 if copy == 0 else (copy * 5 + seed * 11) % 28 + 1     # 5 and 28 share no factor: every day comes up


def copies(raw, count: int, seed: int):
    from pyspark.sql import functions as F

    numbers = raw.sparkSession.range(count).select(F.col("id").cast("int").alias("_copy"))
    days = F.udf(lambda k: shift(k, seed), "int")("_copy")
    frame = raw.crossJoin(F.broadcast(numbers)).withColumn("_days", days)
    renamed = F.when(F.col("_copy") == 0, F.col("_source_file")).otherwise(
        F.concat(F.regexp_replace("_source_file", r"\.dbc$", ""), F.lit("-c"), F.col("_copy").cast("string")))
    moved = {name: F.when(F.col(name).rlike(r"^[0-9]{8}$"), F.date_format(
        F.date_sub(F.to_date(F.col(name), "yyyyMMdd"), F.col("_days")), "yyyyMMdd")).otherwise(F.col(name))
        for name in DATES}
    return frame.withColumns({"_source_file": renamed, **moved}).drop("_copy", "_days")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--landing", default="s3a://warehouse/claims/_landing")
    parser.add_argument("--target", required=True)
    parser.add_argument("--copies", type=int, required=True)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args(argv)
    if "/_bench/" not in args.target or not 1 <= args.copies <= 100:
        parser.error("copies go below a _bench folder, 1 to 100 of them")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("claims-copies")
    try:
        started = time.monotonic()
        raw = spark.read.parquet(f"{args.landing}/rd")
        files = raw.inputFiles()
        copies(raw, args.copies, args.seed).repartition(len(files) * args.copies).write.mode("overwrite") \
            .option("compression", "zstd").parquet(f"{args.target}/rd")
        spark.read.parquet(f"{args.landing}/names.parquet").write.mode("overwrite").parquet(f"{args.target}/names.parquet")
        rows = spark.read.parquet(f"{args.target}/rd").count()
        print(json.dumps(dict(job="claims_copies", copies=args.copies, seed=args.seed, rows=rows,
                              seconds=round(time.monotonic() - started, 1))), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
