"""advanced_gold.run and the bucketing experiment on a real local Iceberg catalog.

Opt in: RUN_SPARK_ANALYTICS_TESTS=1 (needs Java 17, pandas, pyarrow).
"""
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("RUN_SPARK_ANALYTICS_TESTS") != "1",
                                reason="set RUN_SPARK_ANALYTICS_TESTS=1")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    from spark.common.iceberg import ICEBERG_VERSION

    with tempfile.TemporaryDirectory(prefix="hospital-analytics-") as path:
        session = (SparkSession.builder.master("local[2]").appName("analytics-test")
                   .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.extensions",
                           "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                   .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
                   .config("spark.sql.catalog.iceberg.type", "hadoop")
                   .config("spark.sql.catalog.iceberg.warehouse", path)
                   .config("spark.jars.packages",
                           f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}")
                   .getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        for namespace in ("silver", "gold"):
            session.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{namespace}")
        seed_silver(session)
        try:
            yield session, path
        finally:
            session.stop()


def seed_silver(session):
    base = datetime(2026, 11, 1, tzinfo=timezone.utc)
    departments = ["ED", "ICU", "Cardiology", "Pediatrics"]
    encounters, labs, vitals = [], [], []
    for i in range(1200):
        admitted = base + timedelta(hours=i * 7 % (24 * 30))
        department = departments[i % 4]
        stay = float(1 + (i * 37) % 240)
        encounters.append((f"enc-{i}", f"pat-{i % 400}", "inpatient", department, admitted,
                           admitted + timedelta(hours=stay), "discharged", stay))
        for j in range(3):
            labs.append((f"lab-{i}-{j}", f"enc-{i}", (i + j) % 5 == 0, admitted + timedelta(hours=j)))
            vitals.append((f"vit-{i}-{j}", f"enc-{i}", 60 + (i + j) % 50, admitted + timedelta(hours=j)))
    session.createDataFrame(encounters, "encounter_id string, patient_id string, encounter_type string, "
                            "department string, admission_time timestamp, discharge_time timestamp, "
                            "status string, length_of_stay_hours double").writeTo(
        "iceberg.silver.encounters").using("iceberg").createOrReplace()
    session.createDataFrame(labs, "lab_result_id string, encounter_id string, is_abnormal boolean, "
                            "measured_at timestamp").writeTo("iceberg.silver.lab_results").using(
        "iceberg").createOrReplace()
    session.createDataFrame(vitals, "measurement_id string, encounter_id string, heart_rate int, "
                            "measured_at timestamp").writeTo("iceberg.silver.vitals").using(
        "iceberg").createOrReplace()


def test_advanced_gold_writes_both_tables_and_is_rerunnable(spark):
    from spark.analytics.advanced_gold import run

    session, _ = spark
    first = run(session)
    second = run(session)
    assert first["admissions"] == second["admissions"] == 1200
    assert first["departments"] == first["percentile_departments"] == 4
    assert first["tolerance_checked_departments"] == 4  # 300 stays each, above min_rows
    hourly = session.table("iceberg.gold.department_hourly_admissions")
    assert hourly.count() == 4 and hourly.agg({"total": "sum"}).first()[0] == 1200
    los = {r["department"]: r for r in session.table("iceberg.gold.department_los_percentiles").collect()}
    assert set(los) == {"ED", "ICU", "Cardiology", "Pediatrics"}
    assert all(r["discharged_encounters"] == 300 for r in los.values())
    assert all(abs(r["p90_los_hours"] - r["p90_los_hours_approx"]) / r["p90_los_hours"] <= 0.05
               for r in los.values())


def test_bucketing_experiment_reports_plans_and_cleans_up(spark):
    from spark.analytics.bucketing_experiment import run

    session, _ = spark
    with tempfile.TemporaryDirectory() as out:
        report = run(session, buckets=8, repeats=1, output_dir=out)
        saved = json.load(open(os.path.join(out, "bucketing.json")))
        assert os.path.getsize(os.path.join(out, "bucketing-bucketed-plan.txt")) > 0
    assert report["rows"] == {"lab_results": 3600, "vitals": 3600}
    assert report["plain"]["result"] == report["bucketed"]["result"]
    assert report["plain"]["result"]["pairs"] == 1200 * 9
    assert report["plain"]["shuffle_exchanges"] == 2           # both sides shuffled on encounter_id
    assert report["bucketed"]["shuffle_exchanges"] == 0        # storage-partitioned join
    assert report["exchange_removed"] and saved["exchange_removed"]
    assert not session.catalog.tableExists("iceberg.experiments.lab_results_bucketed")
    namespaces = {row[0] for row in session.sql("SHOW NAMESPACES IN iceberg").collect()}
    assert "experiments" not in namespaces


def test_unrelated_experiment_tables_survive_and_do_not_fail_the_run(spark):
    from spark.analytics.bucketing_experiment import run

    session, _ = spark
    session.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.experiments")
    session.sql("CREATE TABLE iceberg.experiments.unrelated (id INT) USING iceberg")
    session.sql("INSERT INTO iceberg.experiments.unrelated VALUES (7)")
    try:
        report = run(session, buckets=2, repeats=1)
        assert report["exchange_removed"]
        assert [r["id"] for r in session.table("iceberg.experiments.unrelated").collect()] == [7]
        assert not session.catalog.tableExists("iceberg.experiments.vitals_bucketed")
    finally:
        session.sql("DROP TABLE IF EXISTS iceberg.experiments.unrelated PURGE")
        session.sql("DROP NAMESPACE IF EXISTS iceberg.experiments")
