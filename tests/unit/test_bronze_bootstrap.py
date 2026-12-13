"""validate_table / bootstrap_bronze in spark/common/bronze.py: drift detection without an Iceberg catalog.

Schemas are built by a local Spark from the source-controlled DDL; the Iceberg
table handle (partition spec, format version, properties, metadata location)
is a small fake of the py4j objects the code reads.
"""
import importlib.util
import unittest
from types import SimpleNamespace

from spark.common import bronze

HAS_SPARK = importlib.util.find_spec("pyspark") is not None
WAREHOUSE = "s3://warehouse/"


class JavaList(list):
    def size(self):
        return len(self)

    def get(self, index):
        return self[index]


def iceberg_table(partitions, *, format_version=2, properties=None, location=None, name="encounters_raw"):
    """Fake org.apache.iceberg.Table with an identity of source ids to column names."""
    columns = {index: column for index, (column, _) in enumerate(partitions, start=1)}
    fields = JavaList(SimpleNamespace(sourceId=lambda i=index: i,
                                      transform=lambda t=transform: SimpleNamespace(toString=lambda: t))
                      for index, (_, transform) in enumerate(partitions, start=1))
    metadata = SimpleNamespace(formatVersion=lambda: format_version,
                               metadataFileLocation=lambda: location or f"{WAREHOUSE}bronze/{name}/metadata/v1.json")
    props = dict(properties if properties is not None else
                 {"write.format.default": "parquet", "write.target-file-size-bytes": "134217728"})
    return SimpleNamespace(spec=lambda: SimpleNamespace(fields=lambda: fields),
                           schema=lambda: SimpleNamespace(findColumnName=lambda i: columns[i]),
                           operations=lambda: SimpleNamespace(current=lambda: metadata),
                           properties=lambda: SimpleNamespace(get=props.get))


class Session:
    """Real local Spark for schemas; fake catalog, SQL log and Iceberg handles."""

    def __init__(self, spark, tables=None, schemas=None, existing=()):
        self.spark = spark
        self.tables = tables or {}
        self.schemas = schemas or {}
        self.existing = set(existing)
        self.statements = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.existing)
        loader = SimpleNamespace(loadIcebergTable=lambda _session, name: self.tables[name])
        self._jvm = SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(iceberg=SimpleNamespace(
            spark=SimpleNamespace(Spark3Util=loader)))))
        self._jsparkSession = object()

    def createDataFrame(self, rows, schema):
        return self.spark.createDataFrame(rows, schema)

    def table(self, name):
        return self.spark.createDataFrame([], self.schemas[name])

    def sql(self, statement):
        self.statements.append(" ".join(statement.split())[:160])
        name = statement.split("iceberg.", 1)[1].split()[0].split("(")[0]
        if statement.startswith("CREATE TABLE"):
            self.existing.add(f"iceberg.{name}")


@unittest.skipUnless(HAS_SPARK, "pyspark is required")
class BronzeBootstrapTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (SparkSession.builder.master("local[1]").appName("bronze-bootstrap-test")
                     .config("spark.ui.enabled", "false").getOrCreate())
        cls.contracts = {contract.name: contract for contract in bronze.load_contracts()}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def session_for(self, contract, **table_kwargs):
        name = f"iceberg.bronze.{contract.name}"
        return Session(self.spark, tables={name: iceberg_table(contract.partitions, name=contract.name,
                                                               **table_kwargs)},
                       schemas={name: contract.columns})

    def test_a_table_that_matches_its_contract_returns_its_metadata_location(self):
        contract = self.contracts["encounters_raw"]
        location = bronze.validate_table(self.session_for(contract), contract, "bronze", WAREHOUSE)
        self.assertEqual(location, "s3://warehouse/bronze/encounters_raw/metadata/v1.json")

    def test_schema_drift_is_rejected(self):
        contract = self.contracts["encounters_raw"]
        session = self.session_for(contract)
        session.schemas["iceberg.bronze.encounters_raw"] = contract.columns.replace(
            "department STRING", "department INT")
        with self.assertRaisesRegex(ValueError, "schema drift"):
            bronze.validate_table(session, contract, "bronze", WAREHOUSE)

    def test_partition_drift_is_rejected(self):
        contract = self.contracts["encounters_raw"]
        session = self.session_for(contract)
        session.tables["iceberg.bronze.encounters_raw"] = iceberg_table((("admission_time", "month"),))
        with self.assertRaisesRegex(ValueError, "partition drift"):
            bronze.validate_table(session, contract, "bronze", WAREHOUSE)

    def test_format_version_and_property_drift_are_rejected(self):
        contract = self.contracts["vitals_raw"]
        cases = {"format version drift": dict(format_version=1),
                 "property drift for write.format.default": dict(properties={
                     "write.format.default": "orc", "write.target-file-size-bytes": "134217728"})}
        for message, kwargs in cases.items():
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                bronze.validate_table(self.session_for(contract, **kwargs), contract, "bronze", WAREHOUSE)

    def test_metadata_outside_the_warehouse_is_rejected(self):
        contract = self.contracts["patients_raw"]
        session = self.session_for(contract, location="s3://other-bucket/bronze/patients_raw/v1.json")
        with self.assertRaisesRegex(ValueError, "outside configured S3 warehouse"):
            bronze.validate_table(session, contract, "bronze", WAREHOUSE)
        # A sibling bucket whose name only starts with the warehouse name is outside too.
        session = self.session_for(contract, location="s3://warehouse-old/bronze/patients_raw/v1.json")
        with self.assertRaisesRegex(ValueError, "outside configured S3 warehouse"):
            bronze.validate_table(session, contract, "bronze", WAREHOUSE)

    def test_bootstrap_accepts_only_the_real_or_an_isolated_smoke_namespace(self):
        for bad in ("silver", "bronze_test", "bronze_smoke_XYZ", "bronze; DROP"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                bronze.bootstrap_bronze(None, namespace=bad)

    def test_bootstrap_checks_existing_tables_before_creating_any(self):
        contracts = self.contracts
        tables = {f"iceberg.bronze.{name}": iceberg_table(c.partitions, name=name) for name, c in contracts.items()}
        schemas = {f"iceberg.bronze.{name}": c.columns for name, c in contracts.items()}
        schemas["iceberg.bronze.vitals_raw"] = contracts["vitals_raw"].columns.replace(
            "heart_rate INT", "heart_rate DOUBLE")
        session = Session(self.spark, tables=tables, schemas=schemas, existing={"iceberg.bronze.vitals_raw"})
        with self.assertRaisesRegex(ValueError, "vitals_raw: schema drift"):
            bronze.bootstrap_bronze(session)
        self.assertEqual(session.statements, ["CREATE NAMESPACE IF NOT EXISTS iceberg.bronze"])

    def test_bootstrap_creates_and_validates_every_table_in_a_smoke_namespace(self):
        namespace = "bronze_smoke_" + "0" * 32
        contracts = self.contracts
        tables = {f"iceberg.{namespace}.{name}": iceberg_table(
            c.partitions, name=name, location=f"{WAREHOUSE}{namespace}/{name}/metadata/v1.json")
            for name, c in contracts.items()}
        schemas = {f"iceberg.{namespace}.{name}": c.columns for name, c in contracts.items()}
        session = Session(self.spark, tables=tables, schemas=schemas)
        import contextlib
        import io
        with contextlib.redirect_stdout(io.StringIO()) as out:
            created = bronze.bootstrap_bronze(session, namespace=namespace)
        self.assertEqual([c.name for c in created], list(bronze.TABLE_NAMES))
        creates = [s for s in session.statements if s.startswith("CREATE TABLE")]
        self.assertEqual(len(creates), 6)
        self.assertTrue(all(f"iceberg.{namespace}." in s for s in creates))
        self.assertEqual(out.getvalue().count("PASS: "), 6)


if __name__ == "__main__":
    unittest.main()
