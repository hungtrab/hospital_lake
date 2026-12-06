"""Add full_name/national_id to existing patient tables (idempotent).

Applies sql/iceberg/migrations/2026_12_patient_identity.sql, skipping columns that
already exist and tables that do not exist yet (bootstrap creates those with the
new contract), then backfills NULL identities with generators.identity so existing
rows equal what the generators write today.
"""

import json
import re
from pathlib import Path

from generators.identity import full_name, national_id
from spark.common.config import SparkConfig
from spark.common.iceberg import create_spark_session

MIGRATION = Path(__file__).resolve().parents[1] / "sql/iceberg/migrations/2026_12_patient_identity.sql"
STATEMENT = re.compile(r"ALTER TABLE (\S+) ADD COLUMN (\w+) STRING AFTER (\w+)")


def main():
    spark = create_spark_session("migrate-patient-identity", SparkConfig.from_env())
    applied, skipped = [], []
    try:
        sql = re.sub(r"--[^\n]*", "", MIGRATION.read_text(encoding="utf-8"))
        for statement in filter(None, (part.strip() for part in sql.split(";"))):
            match = STATEMENT.fullmatch(statement)
            if not match:
                raise ValueError(f"unsupported migration statement: {statement}")
            table, column, _ = match.groups()
            if not spark.catalog.tableExists(table) or column in spark.table(table).columns:
                skipped.append(f"{table}.{column}")
                continue
            spark.sql(statement)
            applied.append(f"{table}.{column}")
        backfilled = {}
        spark.udf.register("synthetic_full_name", lambda pid: full_name(pid) if pid and pid.strip() else None)
        spark.udf.register("synthetic_national_id", lambda pid: national_id(pid) if pid and pid.strip() else None)
        for table in ("iceberg.bronze.patients_raw", "iceberg.silver.patients"):
            if not spark.catalog.tableExists(table) or "full_name" not in spark.table(table).columns:
                continue
            missing = spark.table(table).where("full_name IS NULL AND patient_id IS NOT NULL").count()
            if missing:
                spark.sql(f"UPDATE {table} SET full_name = synthetic_full_name(patient_id), "
                          "national_id = synthetic_national_id(patient_id) "
                          "WHERE full_name IS NULL AND patient_id IS NOT NULL")
            backfilled[table] = missing
        print(json.dumps({"job": "migrate-patient-identity", "applied": applied, "skipped": skipped,
                          "backfilled_rows": backfilled}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
