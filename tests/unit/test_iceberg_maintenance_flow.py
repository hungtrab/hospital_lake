"""Snapshot expiry flow of spark/batch/iceberg_maintenance.py against a fake Spark (no catalog needed).

The fake answers each SQL statement the job issues from a small in-memory
table state, so the tests check which procedures are called, with which
arguments, and how the before/after report and the safety checks behave.
"""
import io
import json
import re
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from types import SimpleNamespace

from spark.batch import iceberg_maintenance as job

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)


class Row(dict):
    def asDict(self):
        return dict(self)

    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return dict.__getitem__(self, key)


class Result:
    def __init__(self, rows):
        self.rows = [Row(row) for row in rows]

    def first(self):
        return self.rows[0] if self.rows else None

    def collect(self):
        return self.rows


class FakeSpark:
    """Tables keyed by name: snapshots, live/retained files, rows per snapshot, properties."""

    def __init__(self, tables, namespaces=("bronze", "silver", "gold")):
        self.tables = tables
        self.namespaces = namespaces
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        if statement == "SHOW NAMESPACES IN iceberg":
            return Result([{"namespace": name} for name in self.namespaces])
        match = re.fullmatch(r"SHOW TABLES IN iceberg\.(\w+)", statement)
        if match:
            return Result([dict(namespace=match[1], tableName=name.rsplit(".", 1)[1], isTemporary=False)
                           for name in self.tables if name.startswith(f"iceberg.{match[1]}.")])
        # Procedures name the table as table => 'ns.name'; everything else uses iceberg.ns.name.
        named = re.search(r"table => '(\w+\.\w+)'", statement)
        table = f"iceberg.{named[1]}" if named else re.search(r"iceberg\.\w+\.\w+", statement)[0]
        state = self.tables[table]
        if f"FROM {table}.snapshots WHERE" in statement:
            wanted = int(re.search(r"snapshot_id = (\d+)", statement)[1])
            return Result([{"n": int(wanted in state["snapshots"])}])
        if f"FROM {table}.snapshots" in statement:
            return Result([{"n": len(state["snapshots"])}])
        if f"FROM {table}.files" in statement:
            return Result([{"files": state["live_files"], "bytes": state["live_bytes"]}])
        if f"FROM {table}.all_files" in statement:
            return Result([{"files": state["retained_files"], "bytes": state["retained_bytes"]}])
        if f"FROM {table}.metadata_log_entries" in statement:
            return Result([{"n": state.get("metadata_log", 3)}])
        if f"FROM {table}.refs" in statement:
            return Result([{"snapshot_id": state["current"]}] if state["current"] else [])
        if "VERSION AS OF" in statement:
            snapshot = int(re.search(r"VERSION AS OF (\d+)", statement)[1])
            return Result([{"n": state["rows"][snapshot]}])
        if statement.startswith("SHOW TBLPROPERTIES"):
            return Result([{"key": k, "value": v} for k, v in state.get("properties", {}).items()])
        if statement.startswith("ALTER TABLE"):
            state.setdefault("properties", {}).update(re.findall(r"'([^']+)'='([^']+)'", statement))
            return Result([])
        if "expire_snapshots" in statement:
            if state.get("fail"):
                raise RuntimeError(state["fail"] + "\nstack trace line")
            removed = state["snapshots"][:-1]
            state["snapshots"] = state["snapshots"][-1:] if not state.get("lose_current") else []
            state["retained_files"] = state["live_files"]
            state["retained_bytes"] = state["live_bytes"]
            return Result([{"deleted_data_files_count": len(removed) * 2, "deleted_manifest_files_count": 1}])
        if "remove_orphan_files" in statement:
            return Result([{"orphan_file_location": f"s3://w/{i}"} for i in range(state.get("orphans", 0))])
        raise AssertionError(f"unexpected statement: {statement}")


def table_state(**overrides):
    state = dict(snapshots=[1, 2, 3], current=3, rows={3: 100}, live_files=4, live_bytes=4000,
                 retained_files=10, retained_bytes=9000)
    state.update(overrides)
    return state


class MaintainTests(unittest.TestCase):
    def test_expires_and_reports_freed_bytes(self):
        spark = FakeSpark({"iceberg.silver.encounters": table_state()})
        report = job.maintain(spark, "iceberg.silver.encounters", retention_hours=24, retain_last=5, now=NOW)
        self.assertEqual(report["before"]["snapshots"], 3)
        self.assertEqual(report["after"]["snapshots"], 1)
        self.assertEqual(report["freed_retained_bytes"], 5000)
        self.assertEqual(report["expired"]["deleted_data_files_count"], 4)
        self.assertEqual(report["rows_at_start_snapshot"], 100)
        self.assertEqual(report["expire_older_than"], "2026-12-12 12:00:00")
        self.assertIsNone(report["orphan_files"])
        call = next(s for s in spark.statements if "expire_snapshots" in s)
        self.assertIn("table => 'silver.encounters'", call)
        self.assertIn("older_than => TIMESTAMP '2026-12-12 12:00:00'", call)
        self.assertIn("retain_last => 5", call)

    def test_sets_metadata_properties_only_once(self):
        state = table_state()
        spark = FakeSpark({"iceberg.gold.daily": state})
        job.maintain(spark, "iceberg.gold.daily", now=NOW)
        self.assertEqual(sum(s.startswith("ALTER TABLE") for s in spark.statements), 1)
        self.assertEqual(state["properties"], job.METADATA_PROPERTIES)
        spark.statements.clear()
        job.maintain(spark, "iceberg.gold.daily", now=NOW)
        self.assertFalse(any(s.startswith("ALTER TABLE") for s in spark.statements))

    def test_dry_run_changes_nothing(self):
        state = table_state(orphans=2)
        spark = FakeSpark({"iceberg.bronze.raw": state})
        report = job.maintain(spark, "iceberg.bronze.raw", dry_run=True, remove_orphans=True, now=NOW)
        self.assertEqual((report["expired"], report["orphan_files"], report["freed_retained_bytes"]), ({}, 2, 0))
        self.assertFalse(any("expire_snapshots" in s or s.startswith("ALTER") for s in spark.statements))
        orphan_call = next(s for s in spark.statements if "remove_orphan_files" in s)
        self.assertIn("dry_run => true", orphan_call)
        self.assertIn("older_than => TIMESTAMP '2026-12-10 12:00:00'", orphan_call)   # 72 h window
        self.assertEqual(state["snapshots"], [1, 2, 3])

    def test_empty_table_has_no_snapshot_to_check(self):
        spark = FakeSpark({"iceberg.gold.empty": table_state(snapshots=[], current=None, rows={})})
        report = job.maintain(spark, "iceberg.gold.empty", now=NOW)
        self.assertEqual(report["rows_at_start_snapshot"], 0)

    def test_fails_when_the_current_snapshot_disappears(self):
        spark = FakeSpark({"iceberg.silver.x": table_state(lose_current=True)})
        with self.assertRaisesRegex(RuntimeError, "snapshot 3 that was current is gone"):
            job.maintain(spark, "iceberg.silver.x", now=NOW)

    def test_fails_when_the_current_snapshot_reads_differently(self):
        state = table_state()
        spark = FakeSpark({"iceberg.silver.x": state})
        original = spark.sql
        reads = []

        def sql(statement):
            result = original(statement)
            if "VERSION AS OF" in statement:
                reads.append(1)
                if len(reads) == 2:
                    return Result([{"n": 99}])
            return result

        spark.sql = sql
        with self.assertRaisesRegex(RuntimeError, "read 99 rows, expected 100"):
            job.maintain(spark, "iceberg.silver.x", now=NOW)


class RunTests(unittest.TestCase):
    def args(self, **overrides):
        values = dict(tables=None, retention_hours=24, retain_last=5, orphan_hours=72, dry_run=False,
                      remove_orphans=False)
        values.update(overrides)
        return SimpleNamespace(**values)

    def test_discovers_tables_in_existing_namespaces_only(self):
        spark = FakeSpark({"iceberg.silver.b": table_state(), "iceberg.silver.a": table_state(),
                           "iceberg.gold.c": table_state()}, namespaces=("silver", "experiments"))
        self.assertEqual(job.discover_tables(spark), ["iceberg.silver.a", "iceberg.silver.b"])

    def test_sums_every_table_into_one_summary(self):
        spark = FakeSpark({"iceberg.silver.a": table_state(), "iceberg.gold.b": table_state()})
        with redirect_stdout(io.StringIO()) as out:
            summary = job.run(spark, self.args())
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([line["job"] for line in lines], ["iceberg_maintenance"] * 2 + ["iceberg_maintenance_summary"])
        self.assertEqual((summary["tables"], summary["freed_retained_bytes"], summary["expired_data_files"]),
                         (2, 10000, 8))
        self.assertEqual(summary["failures"], [])

    def test_one_failing_table_does_not_stop_the_others(self):
        spark = FakeSpark({"iceberg.silver.a": table_state(fail="catalog lock timeout"),
                           "iceberg.silver.b": table_state()})
        with redirect_stdout(io.StringIO()) as out, self.assertLogs(job.LOG, "ERROR"):
            with self.assertRaisesRegex(SystemExit, "1 table"):
                job.run(spark, self.args())
        summary = json.loads(out.getvalue().splitlines()[-1])
        self.assertEqual(summary["tables"], 1)
        self.assertEqual(summary["failures"], [{"table": "iceberg.silver.a", "error": "catalog lock timeout"}])


if __name__ == "__main__":
    unittest.main()
