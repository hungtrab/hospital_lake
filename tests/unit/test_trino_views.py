"""The Lambda serving view reads the batch Gold table and the live table defined next to it."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
VIEWS = (ROOT / "sql/trino/views.sql").read_text()
TYPES = {"date": "date", "string": "varchar", "varchar": "varchar", "bigint": "bigint"}


def columns(text, table):
    match = re.search(rf"CREATE TABLE IF NOT EXISTS iceberg\.gold\.{table}\s*\((.*?)\)\s*(?:USING|WITH)", text, re.S)
    assert match, table
    return [(name, TYPES[kind.lower()]) for name, kind in (part.split()[:2] for part in match[1].split(","))]


def test_live_table_matches_the_live_job():
    live_job = (ROOT / "spark/batch/live_daily_gold.py").read_text()
    assert columns(VIEWS, "live_department_daily_metrics") == columns(live_job, "live_department_daily_metrics")
    assert "days(date)" in live_job and "day(date)" in VIEWS   # same Iceberg partition transform


def test_view_reads_batch_gold_and_the_live_table():
    read = set(re.findall(r"(?:FROM|JOIN)\s+iceberg\.gold\.(\w+)", VIEWS))
    assert read == {"department_daily_metrics", "live_department_daily_metrics"}
    batch_ddl = (ROOT / "sql/iceberg/create_gold_tables.sql").read_text()
    assert "CREATE TABLE IF NOT EXISTS iceberg.gold.department_daily_metrics" in batch_ddl
    # The batch benchmark drops every table in the batch DDL; the live table must not be there.
    assert "live_department_daily_metrics" not in batch_ddl
