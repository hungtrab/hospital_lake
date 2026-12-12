"""Nightly batch recompute: the stream part of Silver, then batch Gold, then the long-stay model.

    python -m spark.batch.nightly_recompute [--cutoff 2026-12-12T00:00:00Z] [--skip-ml]

Runs on GKE as the ScheduledSparkApplication ``nightly-recompute``
(infra/k8s/spark/nightly-recompute.yaml). The cutoff defaults to 00:00 UTC of
the run day; every step uses it, so a rerun with the same cutoff and the same
raw events gives the same Silver, Gold and quarantine rows:

1. ``bronze_to_silver --part stream``: rebuild the stream part of Silver from
   ``bronze.stream_events_raw`` (events before the cutoff);
2. ``silver_to_gold`` with ``GOLD_AS_OF = cutoff``: batch Gold from all of Silver;
3. ``los_mlp`` with ``--as-of cutoff``: retrain the model, every stream visit included;
4. ``compact_tables.compact_live``: merge the small files the stream wrote into its
   append-only tables during the day (the stream keeps running).

The steps share one Spark session. A failed step stops the run (exit 1); each
table is replaced by its own commit, so readers keep the previous version.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from datetime import datetime, timezone

from spark.batch import bronze_to_silver, compact_tables, silver_to_gold
from spark.ml import los_mlp

LOG = logging.getLogger(__name__)
JOB = "nightly_recompute"


def default_cutoff(now: datetime) -> datetime:
    """00:00 UTC of the day ``now`` falls on (UTC)."""
    return now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cutoff", type=lambda value: datetime.fromisoformat(value.replace("Z", "+00:00")),
                        help="keep stream events before this time (ISO 8601, UTC if no zone; "
                             "default 00:00 UTC today)")
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--skip-ml", action="store_true", help="do not retrain the long-stay model")
    parser.add_argument("--skip-compact", action="store_true",
                        help="do not merge the small files of the stream tables")
    args = parser.parse_args(argv)
    cutoff = args.cutoff or default_cutoff(datetime.now(timezone.utc))
    args.cutoff = (cutoff if cutoff.tzinfo else cutoff.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    return args


def create_session():
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("hospital-lake-nightly-recompute", SparkConfig.from_env())
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def run_silver(spark, *, cutoff, catalog="iceberg"):
    return bronze_to_silver.run(spark, catalog=catalog, part="stream", cutoff=cutoff)


def run_gold(spark, args):
    return silver_to_gold.run(spark, args)


def run_ml(spark, args, run_id):
    return los_mlp.run(spark, args, run_id)


def run_compact(spark):
    return [compact_tables.compact_live(spark, table) for table in compact_tables.STREAM_APPEND_TABLES]


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    as_of = args.cutoff.isoformat().replace("+00:00", "Z")
    # Every step's settings are checked before Spark starts (a missing GOLD_* variable exits here).
    gold_args = silver_to_gold.parse_args(["--catalog", args.catalog, "--as-of", as_of])
    LOG.info(json.dumps(dict(job=JOB, step="start", cutoff=as_of, skip_ml=args.skip_ml,
                             skip_compact=args.skip_compact)))
    steps = [("silver_stream_part", lambda spark: run_silver(spark, cutoff=args.cutoff, catalog=args.catalog)),
             ("gold", lambda spark: run_gold(spark, gold_args))]
    if not args.skip_ml:
        ml_args = los_mlp.parse_args(["--catalog", args.catalog, "--as-of", as_of])
        steps.append(("model", lambda spark: run_ml(spark, ml_args, uuid.uuid4().hex[:12])))
    if not args.skip_compact:
        steps.append(("compact", run_compact))
    started = time.monotonic()
    spark = create_session()
    try:
        for name, step in steps:
            began = time.monotonic()
            result = step(spark)
            LOG.info(json.dumps(dict(job=JOB, step=name, cutoff=as_of,
                                     duration_seconds=round(time.monotonic() - began, 2), result=result),
                                sort_keys=True, default=str))
    except Exception:  # noqa: BLE001 - logged with its step, then the run fails visibly
        LOG.exception("job=%s failed cutoff=%s", JOB, as_of)
        return 1
    finally:
        spark.stop()
    LOG.info(json.dumps(dict(job=JOB, step="done", cutoff=as_of,
                             duration_seconds=round(time.monotonic() - started, 2))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
