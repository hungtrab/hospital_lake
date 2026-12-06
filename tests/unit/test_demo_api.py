from datetime import datetime, timezone

import pytest

from dashboard.hospital import demo_api


@pytest.mark.parametrize("sql", [
    "SELECT 1", "with x as (select 1) select * from x", "SHOW TABLES FROM iceberg.silver",
    "describe iceberg.gold.icu_occupancy", "SELECT 'drop table x' AS text", "SELECT * FROM system.tables",
])
def test_read_only_sql_is_accepted(sql):
    assert demo_api.check_read_only(sql + ";") == sql


@pytest.mark.parametrize("sql", [
    "DROP TABLE iceberg.bronze.patients_raw", "INSERT INTO t VALUES (1)", "SELECT 1; DROP TABLE t",
    "WITH x AS (SELECT 1) DELETE FROM t", "ALTER TABLE t ADD COLUMN c int", "", "x" * 4001,
    "SELECT * FROM t; SELECT 2", "CALL iceberg.system.expire_snapshots('a')", "SET SESSION x = 1",
])
def test_writes_and_multiple_statements_are_rejected(sql):
    with pytest.raises(ValueError):
        demo_api.check_read_only(sql)


def test_literals():
    assert demo_api._literal(None) == "NULL"
    assert demo_api._literal("O'Brien") == "'O''Brien'"
    assert demo_api._literal(True) == "TRUE" and demo_api._literal(3) == "3"
    assert demo_api._literal(datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)) == \
        "TIMESTAMP '2026-01-02 03:04:05.000000 UTC'"


def test_example_batch_is_isolated_and_dirty():
    batch_id, data = demo_api.example_batch(now=1_765_000_000)
    assert batch_id == "web-demo-1765000000"
    patients = [r["patient_id"] for r in data["patients"]]
    assert len(patients) == 15 and all(p.startswith("P9") for p in patients)
    assert all(r["encounter_id"].startswith("E9") for r in data["encounters"])
    assert all(r["full_name"] and r["national_id"].startswith("000") for r in data["patients"])
    again_id, again = demo_api.example_batch(now=1_765_000_000)
    assert again == data  # deterministic per second


def test_preview_rejects_arbitrary_names():
    for name in ("bronze.patients_raw; DROP", "system.runtime", "silver", "gold.x y"):
        with pytest.raises(ValueError):
            demo_api.preview(None, name)
