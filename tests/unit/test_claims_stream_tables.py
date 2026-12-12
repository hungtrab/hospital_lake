"""The stream job against real local Iceberg tables: nothing lost, nothing twice, and few files left behind.

Needs its own JVM with the Iceberg runtime: ``make test-silver-parts`` (RUN_ICEBERG_TESTS=1).
"""
import datetime as dt
import os

import pytest

from spark.claims import stream
from tests.unit.test_claims_stream import NOW, event

pytestmark = pytest.mark.skipif(os.environ.get("RUN_ICEBERG_TESTS") != "1", reason="make test-silver-parts")
PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.0"


class Serving:
    def __init__(self):
        self.rows = {}

    def insert(self, table, rows):
        self.rows.update({(row["kafka_partition"], row["kafka_offset"]): row for row in rows})


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]").appName("claims-stream-tables")
               .config("spark.jars.packages", PACKAGE)
               .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
               .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
               .config("spark.sql.catalog.iceberg.type", "hadoop")
               .config("spark.sql.catalog.iceberg.warehouse", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    stream.ensure_tables(session)
    yield session
    session.stop()


def test_batches_a_restart_and_the_tidying_lose_and_repeat_nothing(spark, monkeypatch):
    monkeypatch.setattr(stream, "TIDY_EVERY", 21)                        # once, beside the batches that follow
    def records(first, values):
        return spark.createDataFrame(
            [("t", 0, first + i, NOW, bytearray(value.encode())) for i, value in enumerate(values)],
            "topic string, partition int, offset bigint, timestamp timestamp, value binary")

    def count(table):
        return spark.table(table).count()

    serving, state = Serving(), {}
    for n in range(24):
        stream.write_microbatch(records(n, [event(event_id=f"e{n}")]), n, client=serving, state=state)
    last = records(24, [event(event_id="e24"), event(event_id="e3"), "{broken"])
    stream.write_microbatch(last, 24, client=serving, state=state)
    stream.write_microbatch(last, 24, client=serving, state={})          # the same batch again after a restart
    assert [count(t) for t in (stream.BRONZE, stream.SILVER, stream.QUARANTINE)] == [27, 25, 1]
    assert [serving.rows[0, n]["outcome"] for n in (24, 25, 26)] == ["ACCEPTED", "DUPLICATE", "REJECTED"]

    state["tidying"].join()
    assert count(f"{stream.BRONZE}.files") < 10
    later = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=3)
    stream._tidy(spark, state["newest"], now=later)
    assert [count(t) for t in (stream.BRONZE, stream.SILVER, stream.QUARANTINE)] == [27, 25, 1]
    for table in (stream.BRONZE, stream.SILVER):
        assert count(f"{table}.files") < 10                             # 25 batches wrote a file each
        assert count(f"{table}.snapshots") <= stream.KEPT_SNAPSHOTS
