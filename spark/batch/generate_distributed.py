"""Generate a large synthetic batch in parallel on Spark executors.

The single-process generator keeps one dataset in memory, which limits it to a few
million rows. Here the patient range is split into shards; each Spark task runs the
same generator for its shard (own seed, patient-number offset and ID prefix, so IDs
never collide) and uploads the six Parquet files straight to the MinIO landing
zone:

    <landing>/<batch_id>/<entity>/part-<shard>.parquet

ingest_bronze then reads each entity directory as one input. Re-running with the
same arguments regenerates byte-identical shards, so the batch stays idempotent.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import tempfile
import time
from pathlib import Path

ENTITIES = ("patients", "encounters", "lab_results", "medications", "vitals", "bed_events")


def shard_plan(total_patients: int, shard_patients: int, seed: int, first_shard: int = 0) -> list[dict]:
    """first_shard > 0 continues an earlier batch: shard g covers patients g*shard_patients+1 ...
    so a follow-up batch with the same seed and shard size adds new patients instead of
    regenerating the first ones."""
    if total_patients < 1 or shard_patients < 1 or first_shard < 0:
        raise ValueError("patients and shard size must be positive, first shard non-negative")
    shards = (total_patients + shard_patients - 1) // shard_patients
    if first_shard + shards > 9999:
        raise ValueError("at most 9,999 shards (4-digit ID prefix)")
    return [dict(shard=k, offset=(first_shard + k) * shard_patients,
                 patients=min(shard_patients, total_patients - k * shard_patients),
                 seed=seed * 10_007 + first_shard + k, prefix=f"{first_shard + k:04d}") for k in range(shards)]


def day_shards(first: dt.date, last: dt.date, days: int) -> list[dict]:
    """Ranges of days for the history from real admissions (generators/batch_generator/history.py)."""
    if days < 1 or last < first:
        raise ValueError("the last day must not be before the first, and a shard needs at least one day")
    starts = [first + dt.timedelta(days=offset) for offset in range(0, (last - first).days + 1, days)]
    return [dict(shard=k, first=start.isoformat(), last=min(start + dt.timedelta(days=days - 1), last).isoformat())
            for k, start in enumerate(starts)]


def _object_store():
    from pyarrow import fs

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    scheme, _, host = endpoint.partition("://")
    return fs.S3FileSystem(access_key=os.environ["MINIO_ACCESS_KEY"], secret_key=os.environ["MINIO_SECRET_KEY"],
                           endpoint_override=host, scheme=scheme or "http",
                           region=os.environ.get("MINIO_REGION", "us-east-1"))


def write_shard(task: dict, target: str) -> dict:
    """Generate one shard locally, upload its six files, return row counts."""
    from generators.batch_generator.generate import main as generate

    started = time.monotonic()
    store = _object_store()
    bucket_path = target.split("://", 1)[1].rstrip("/")
    with tempfile.TemporaryDirectory(prefix=f"shard-{task['shard']}-") as tmp:
        out = Path(tmp)
        generate(["--patients", str(task["patients"]), "--seed", str(task["seed"]),
                  "--patient-offset", str(task["offset"]), "--id-prefix", task["prefix"],
                  "--output-dir", str(out)])
        rows = json.loads((out / "_manifest.json").read_text())["row_counts"]
        size = _upload(out, store, bucket_path, task["shard"])
    return dict(shard=task["shard"], rows=sum(rows.values()), bytes=size,
                seconds=round(time.monotonic() - started, 2))


def _upload(out: Path, store, bucket_path: str, shard: int, names=ENTITIES) -> int:
    from pyarrow import fs as pafs

    size = 0
    for entity in names:
        local = out / f"{entity}.parquet"
        size += local.stat().st_size
        pafs.copy_files(str(local), f"{bucket_path}/{entity}/part-{shard:05d}.parquet", destination_filesystem=store)
    return size


def write_history_shard(task: dict, target: str) -> dict:
    """One range of days of the history from real admissions."""
    from generators.batch_generator.history import write_days
    from generators.hospital_model import Templates

    started = time.monotonic()
    store = _object_store()
    templates = Templates.load(task["admissions"].split("://", 1)[1].rstrip("/"), store)
    with tempfile.TemporaryDirectory(prefix=f"days-{task['shard']}-") as tmp:
        rows = write_days(templates, dt.date.fromisoformat(task["first"]), dt.date.fromisoformat(task["last"]),
                          history_end=dt.date.fromisoformat(task["history_end"]), seed=task["seed"],
                          shard=task["shard"], output_dir=Path(tmp), scale=task["scale"])
        size = _upload(Path(tmp), store, target.split("://", 1)[1].rstrip("/"), task["shard"],
                       (*ENTITIES, "open_visits"))
    return dict(shard=task["shard"], rows=sum(rows.values()), encounters=rows["encounters"], bytes=size,
                seconds=round(time.monotonic() - started, 2))


def generate_distributed(spark, *, patients: int, shard_patients: int, seed: int,
                         landing_uri: str, batch_id: str, first_shard: int = 0) -> dict:
    plan = shard_plan(patients, shard_patients, seed, first_shard)
    return _run_shards(spark, plan, write_shard, landing_uri, batch_id)


def generate_history(spark, *, admissions: str, first: dt.date, last: dt.date, days_per_shard: int, seed: int,
                     scale: int, landing_uri: str, batch_id: str) -> dict:
    """The history from ``first`` to ``last`` built on real admissions (generators/hospital_model.py)."""
    plan = [dict(task, admissions=admissions, history_end=last.isoformat(), seed=seed, scale=scale)
            for task in day_shards(first, last, days_per_shard)]
    return _run_shards(spark, plan, write_history_shard, landing_uri, batch_id)


def _clear_target(spark, target: str) -> None:
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(target)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        filesystem.delete(path, True)  # same arguments regenerate identical shards


def _run_shards(spark, plan, write, landing_uri: str, batch_id: str) -> dict:
    target = f"{landing_uri.rstrip('/')}/{batch_id}"
    _clear_target(spark, target)
    results = (spark.sparkContext.parallelize(plan, len(plan))
               .map(lambda task: write(task, target)).collect())
    summary = dict(job="batch_pipeline", phase="distributed_generate", target=target, shards=len(plan),
                   rows=sum(r["rows"] for r in results), bytes=sum(r["bytes"] for r in results),
                   slowest_shard_seconds=max(r["seconds"] for r in results))
    print(json.dumps(summary), flush=True)
    return dict(summary, target=target)
