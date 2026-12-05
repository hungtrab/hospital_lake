"""Expire old Iceberg snapshots and remove orphan files, with before/after measurement.

Every commit (each streaming MERGE micro-batch, each hourly overwrite) keeps the
replaced data files alive for time travel until its snapshot is expired. Without
this job the warehouse only grows. For each table the job:

1. measures snapshots, live data files/bytes and bytes still referenced by any snapshot;
2. sets metadata-log retention properties so old metadata.json files are dropped;
3. runs expire_snapshots(older_than = now - retention, retain_last = N);
4. optionally (--remove-orphans) runs remove_orphan_files(older_than = now -
   orphan window) for files no snapshot references (failed writes). It lists
   storage through a Hadoop FileSystem, so on MinIO it needs hadoop-aws with
   fs.s3.impl mapped to S3A; snapshot expiry alone needs neither;
5. measures again and checks that the snapshot that was current before the run
   still exists and reads the same row count.

It is safe while writers run: expiry never removes the current snapshot, and the
orphan window (default 72 h) must stay longer than any single write.
"""

import argparse
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone


LOG = logging.getLogger(__name__)
JOB = "iceberg_maintenance"
NAMESPACES = ("bronze", "silver", "gold")
METADATA_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}
_TABLE = re.compile(r"iceberg\.(bronze|silver|gold)\.[A-Za-z_][A-Za-z0-9_]*")


def discover_tables(spark, namespaces=NAMESPACES):
    """Fully qualified Iceberg tables in the given namespaces that exist."""
    existing = {row[0] for row in spark.sql("SHOW NAMESPACES IN iceberg").collect()}
    tables = []
    for namespace in namespaces:
        if namespace not in existing:
            continue
        for row in spark.sql(f"SHOW TABLES IN iceberg.{namespace}").collect():
            name = row["tableName"]
            if not row["isTemporary"]:
                tables.append(f"iceberg.{namespace}.{name}")
    return sorted(tables)


def measure(spark, table):
    """Snapshot count, live files/bytes, and distinct data bytes across all snapshots."""
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"]
    live = spark.sql(f"SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes "
                     f"FROM {table}.files").first()
    retained = spark.sql(
        f"SELECT count(*) AS files, coalesce(sum(size), 0) AS bytes FROM ("
        f"SELECT file_path, max(file_size_in_bytes) AS size FROM {table}.all_files GROUP BY file_path)"
    ).first()
    metadata = spark.sql(f"SELECT count(*) AS n FROM {table}.metadata_log_entries").first()["n"]
    return {"snapshots": snapshots, "live_files": live["files"], "live_bytes": live["bytes"],
            "retained_files": retained["files"], "retained_bytes": retained["bytes"],
            "metadata_log_entries": metadata}


def current_snapshot(spark, table):
    """(snapshot_id, row count read at that snapshot) or (None, 0) for an empty table.

    The main branch ref is the table's current snapshot (correct after a rollback,
    unlike the newest commit).
    """
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    if row is None:
        return None, 0
    snapshot_id = row["snapshot_id"]
    rows = spark.sql(f"SELECT count(*) AS n FROM {table} VERSION AS OF {snapshot_id}").first()["n"]
    return snapshot_id, rows


def _sql_timestamp(instant):
    return instant.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def maintain(spark, table, *, retention_hours=24, retain_last=5, orphan_hours=72,
             dry_run=False, remove_orphans=False, now=None):
    """Run snapshot expiry and orphan removal on one table and return a report."""
    if not _TABLE.fullmatch(table):
        raise ValueError(f"{table!r} is not a simple iceberg.bronze/silver/gold identifier")
    if retention_hours < 1 or retain_last < 1:
        raise ValueError("retention_hours and retain_last must be at least 1")
    if remove_orphans and orphan_hours < max(24, retention_hours):
        raise ValueError("orphan_hours must be at least 24 and not below retention_hours")
    now = now or datetime.now(timezone.utc)
    short_name = table[len("iceberg."):]
    started = time.monotonic()
    before = measure(spark, table)
    snapshot_id, rows = current_snapshot(spark, table)
    expire_before = _sql_timestamp(now - timedelta(hours=retention_hours))
    orphan_before = _sql_timestamp(now - timedelta(hours=orphan_hours))

    expired = {}
    if not dry_run:
        current = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        missing = {k: v for k, v in METADATA_PROPERTIES.items() if current.get(k) != v}
        if missing:  # avoid one extra metadata commit per table on every run
            settings = ", ".join(f"'{key}'='{value}'" for key, value in missing.items())
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({settings})")
        result = spark.sql(
            f"CALL iceberg.system.expire_snapshots(table => '{short_name}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => {retain_last})").first()
        expired = {key: int(value) for key, value in result.asDict().items()}
    orphans = None
    if remove_orphans:
        orphans = spark.sql(
            f"CALL iceberg.system.remove_orphan_files(table => '{short_name}', "
            f"older_than => TIMESTAMP '{orphan_before}', dry_run => {str(dry_run).lower()})").collect()

    after = measure(spark, table)
    if snapshot_id is not None:
        kept = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots "
                         f"WHERE snapshot_id = {snapshot_id}").first()["n"]
        if not kept:
            raise RuntimeError(f"{table}: snapshot {snapshot_id} that was current is gone")
        reread = spark.sql(f"SELECT count(*) AS n FROM {table} VERSION AS OF {snapshot_id}").first()["n"]
        if reread != rows:
            raise RuntimeError(f"{table}: snapshot {snapshot_id} read {reread} rows, expected {rows}")
    return {"job": JOB, "table": table, "dry_run": dry_run, "rows_at_start_snapshot": rows,
            "expire_older_than": expire_before, "retain_last": retain_last,
            "orphan_older_than": orphan_before, "expired": expired,
            "orphan_files": None if orphans is None else len(orphans), "before": before, "after": after,
            "freed_retained_bytes": before["retained_bytes"] - after["retained_bytes"],
            "duration_seconds": round(time.monotonic() - started, 3)}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--table", action="append", dest="tables",
                        help="iceberg.<ns>.<table>; repeatable. Default: every table in bronze/silver/gold")
    parser.add_argument("--retention-hours", type=int, default=24)
    parser.add_argument("--retain-last", type=int, default=5)
    parser.add_argument("--orphan-hours", type=int, default=72)
    parser.add_argument("--remove-orphans", action="store_true",
                        help="also delete unreferenced files older than --orphan-hours (needs S3A on MinIO)")
    parser.add_argument("--dry-run", action="store_true",
                        help="measure and list orphan files without expiring or deleting anything")
    args = parser.parse_args(argv)
    for table in args.tables or ():
        if not _TABLE.fullmatch(table):
            parser.error(f"--table {table!r} must look like iceberg.silver.encounters")
    if args.retention_hours < 1 or args.retain_last < 1:
        parser.error("--retention-hours and --retain-last must be at least 1")
    if args.remove_orphans and args.orphan_hours < max(24, args.retention_hours):
        parser.error("--orphan-hours must be at least 24 and not below --retention-hours")
    return args


def run(spark, args):
    """Maintain every selected table; one failing table never stops the others."""
    started = time.monotonic()
    failures = []
    totals = {"tables": 0, "freed_retained_bytes": 0, "expired_data_files": 0, "orphan_files": 0}
    tables = args.tables or discover_tables(spark)
    for table in tables:
        try:
            report = maintain(spark, table, retention_hours=args.retention_hours,
                              retain_last=args.retain_last, orphan_hours=args.orphan_hours,
                              dry_run=args.dry_run, remove_orphans=args.remove_orphans)
        except Exception as error:  # one bad table must not stop the others; reported below
            message = str(error).splitlines()[0][:500] if str(error) else type(error).__name__
            LOG.error("job=%s table=%s error=%s", JOB, table, message)
            failures.append({"table": table, "error": message})
            continue
        print(json.dumps(report, sort_keys=True), flush=True)
        totals["tables"] += 1
        totals["freed_retained_bytes"] += report["freed_retained_bytes"]
        totals["expired_data_files"] += report["expired"].get("deleted_data_files_count", 0)
        totals["orphan_files"] += report["orphan_files"] or 0
    summary = dict(job=f"{JOB}_summary", dry_run=args.dry_run, failures=failures,
                   duration_seconds=round(time.monotonic() - started, 2), **totals)
    print(json.dumps(summary, sort_keys=True), flush=True)
    if failures:
        raise SystemExit(f"{len(failures)} table(s) failed maintenance")
    return summary


def main(argv=None):
    from spark.common.config import SparkConfig
    from spark.common.iceberg import create_spark_session

    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = create_spark_session("hospital-lake-iceberg-maintenance", SparkConfig.from_env())
    try:
        return run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
