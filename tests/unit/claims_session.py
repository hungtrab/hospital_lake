"""A small local Spark session and a sample stay, shared by the tests of spark/claims."""
import pytest


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[1]").appName("claims-rules")
               .config("spark.sql.ansi.enabled", "true").config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield session
    session.stop()
