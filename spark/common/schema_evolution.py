"""Small Iceberg schema-evolution helpers shared by batch jobs."""

from __future__ import annotations

import logging
from typing import Dict, List

LOGGER = logging.getLogger(__name__)


def add_missing_columns(spark, table: str, columns: Dict[str, str]) -> List[str]:
    """Add each ``name: type`` column the table lacks (appended at the end); return the names added.

    Rows written before a column existed read it as NULL. Running it again adds nothing.
    """
    existing = {name.lower() for name in spark.table(table).columns}
    added = []
    for name, kind in columns.items():
        if name.lower() not in existing:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")
            LOGGER.info("added column %s %s to %s", name, kind, table)
            added.append(name)
    return added
