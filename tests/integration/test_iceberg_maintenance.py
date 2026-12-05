"""Real Iceberg snapshot expiry and orphan cleanup on a local hadoop catalog."""
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("RUN_MAINTENANCE_TESTS") != "1",
                                reason="set RUN_MAINTENANCE_TESTS=1")
TABLE = "iceberg.silver.maintenance_fixture"


@pytest.fixture(scope="module")
def spark_and_warehouse():
    from pyspark.sql import SparkSession
    from spark.common.iceberg import ICEBERG_VERSION

    with tempfile.TemporaryDirectory(prefix="hospital-maintenance-") as path:
        spark = (SparkSession.builder.master("local[2]").appName("maintenance-test")
                 .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.extensions",
                         "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                 .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
                 .config("spark.sql.catalog.iceberg.type", "hadoop")
                 .config("spark.sql.catalog.iceberg.warehouse", path)
                 .config("spark.jars.packages",
                         f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            yield spark, Path(path)
        finally:
            spark.stop()


def build_history(spark, commits=8):
    """A table rewritten by MERGE several times, like the streaming Silver sink."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} (id BIGINT, status STRING) USING iceberg "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"INSERT INTO {TABLE} SELECT id, 'admitted' FROM range(200)")
    for commit in range(commits):
        spark.range(200).selectExpr("id", f"'state-{commit}' AS status").createOrReplaceTempView("batch")
        spark.sql(f"MERGE INTO {TABLE} t USING batch s ON t.id = s.id "
                  "WHEN MATCHED THEN UPDATE SET status = s.status")


def plant_orphan(warehouse, name, age_hours):
    data_dir = warehouse / "silver" / "maintenance_fixture" / "data"
    path = data_dir / name
    path.write_bytes(b"not referenced by any snapshot")
    stamp = time.time() - age_hours * 3600
    os.utime(path, (stamp, stamp))
    return path


def test_expiry_frees_old_files_and_keeps_current_data(spark_and_warehouse):
    from spark.batch.iceberg_maintenance import discover_tables, maintain

    spark, warehouse = spark_and_warehouse
    build_history(spark)
    old_orphan = plant_orphan(warehouse, "orphan-old.parquet", age_hours=24 * 10)
    fresh_orphan = plant_orphan(warehouse, "orphan-fresh.parquet", age_hours=1)
    expected = {(r["id"], r["status"]) for r in spark.table(TABLE).collect()}
    assert TABLE in discover_tables(spark)

    # Pretend two days passed so every snapshot is older than the 24 h retention.
    later = datetime.now(timezone.utc) + timedelta(hours=48)
    report = maintain(spark, TABLE, retention_hours=24, retain_last=2, orphan_hours=72, now=later,
                      remove_orphans=True)

    assert report["before"]["snapshots"] == 9
    assert report["after"]["snapshots"] == 2
    assert report["expired"]["deleted_data_files_count"] > 0
    assert report["after"]["retained_bytes"] < report["before"]["retained_bytes"]
    assert report["freed_retained_bytes"] > 0
    assert report["after"]["live_bytes"] == report["before"]["live_bytes"]
    assert report["rows_at_start_snapshot"] == 200
    assert {(r["id"], r["status"]) for r in spark.table(TABLE).collect()} == expected
    # Orphan window: now(+48 h) - 72 h = 24 h ago. Only the 10-day-old file goes.
    assert report["orphan_files"] == 1
    assert not old_orphan.exists()
    assert fresh_orphan.exists()
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {TABLE}").collect()}
    assert properties["write.metadata.delete-after-commit.enabled"] == "true"


def test_dry_run_changes_nothing(spark_and_warehouse):
    from spark.batch.iceberg_maintenance import maintain

    spark, warehouse = spark_and_warehouse
    build_history(spark, commits=3)
    orphan = plant_orphan(warehouse, "orphan-dry.parquet", age_hours=24 * 10)
    later = datetime.now(timezone.utc) + timedelta(hours=48)
    report = maintain(spark, TABLE, retain_last=1, now=later, dry_run=True, remove_orphans=True)

    assert report["expired"] == {}
    assert report["orphan_files"] >= 1
    assert orphan.exists()
    assert report["after"]["snapshots"] == report["before"]["snapshots"] == 4


def test_recent_snapshots_inside_retention_are_kept(spark_and_warehouse):
    from spark.batch.iceberg_maintenance import maintain

    spark, _ = spark_and_warehouse
    build_history(spark, commits=3)
    report = maintain(spark, TABLE, retention_hours=24, retain_last=1)  # real "now"
    assert report["after"]["snapshots"] == report["before"]["snapshots"] == 4
    assert report["expired"]["deleted_data_files_count"] == 0
    assert report["orphan_files"] is None  # orphan cleanup is opt-in


def test_current_snapshot_follows_rollback_not_newest_commit(spark_and_warehouse):
    from spark.batch.iceberg_maintenance import current_snapshot

    spark, _ = spark_and_warehouse
    build_history(spark, commits=2)
    ids = [r["snapshot_id"] for r in spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots "
                                                 "ORDER BY committed_at").collect()]
    spark.sql(f"CALL iceberg.system.rollback_to_snapshot('silver.maintenance_fixture', {ids[0]})")
    assert current_snapshot(spark, TABLE) == (ids[0], 200)


def test_second_run_adds_no_metadata_commit(spark_and_warehouse):
    from spark.batch.iceberg_maintenance import maintain

    spark, _ = spark_and_warehouse
    build_history(spark, commits=1)
    first = maintain(spark, TABLE)
    second = maintain(spark, TABLE)
    assert second["before"]["metadata_log_entries"] == first["after"]["metadata_log_entries"]
    assert second["after"]["metadata_log_entries"] == second["before"]["metadata_log_entries"]


def test_one_failing_table_does_not_stop_the_others(spark_and_warehouse, capsys):
    import json
    from spark.batch.iceberg_maintenance import parse_args, run

    spark, _ = spark_and_warehouse
    build_history(spark, commits=1)
    args = parse_args(["--table", "iceberg.silver.does_not_exist", "--table", TABLE])
    with pytest.raises(SystemExit, match="1 table"):
        run(spark, args)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert [r["table"] for r in lines if r["job"] == "iceberg_maintenance"] == [TABLE]
    summary = lines[-1]
    assert summary["tables"] == 1 and summary["failures"][0]["table"] == "iceberg.silver.does_not_exist"
