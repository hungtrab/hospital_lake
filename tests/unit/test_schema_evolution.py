"""add_missing_columns in spark/common/schema_evolution.py with a fake Spark session."""
import unittest

from spark.common.schema_evolution import add_missing_columns


class FakeSpark:
    def __init__(self, columns):
        self.columns = list(columns)
        self.statements = []

    def table(self, name):
        return type("Frame", (), {"columns": list(self.columns)})()

    def sql(self, statement):
        self.statements.append(statement)
        self.columns.append(statement.split("ADD COLUMN ", 1)[1].split()[0])


class AddMissingColumnsTests(unittest.TestCase):
    def test_adds_only_the_missing_columns_in_the_given_order(self):
        spark = FakeSpark(["encounter_id", "department"])
        added = add_missing_columns(spark, "iceberg.silver.encounters",
                                    {"department": "STRING", "sim_speed": "INT", "urgent": "BOOLEAN"})
        self.assertEqual(added, ["sim_speed", "urgent"])
        self.assertEqual(spark.statements, ["ALTER TABLE iceberg.silver.encounters ADD COLUMN sim_speed INT",
                                            "ALTER TABLE iceberg.silver.encounters ADD COLUMN urgent BOOLEAN"])

    def test_names_are_compared_without_case(self):
        spark = FakeSpark(["Encounter_ID", "SIM_SPEED"])
        self.assertEqual(add_missing_columns(spark, "iceberg.silver.encounters", {"sim_speed": "INT"}), [])
        self.assertEqual(spark.statements, [])

    def test_running_twice_adds_nothing_the_second_time(self):
        spark = FakeSpark(["encounter_id"])
        columns = {"diagnosis_code": "STRING"}
        self.assertEqual(add_missing_columns(spark, "iceberg.silver.encounters", columns), ["diagnosis_code"])
        self.assertEqual(add_missing_columns(spark, "iceberg.silver.encounters", columns), [])
        self.assertEqual(len(spark.statements), 1)

    def test_logs_each_added_column(self):
        spark = FakeSpark([])
        with self.assertLogs("spark.common.schema_evolution", "INFO") as logs:
            add_missing_columns(spark, "iceberg.gold.x", {"a": "DOUBLE"})
        self.assertIn("added column a DOUBLE to iceberg.gold.x", logs.output[0])


if __name__ == "__main__":
    unittest.main()
