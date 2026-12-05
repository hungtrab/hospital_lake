"""Argument and safety-window validation for the Iceberg maintenance job (no Spark)."""
import unittest

from spark.batch import iceberg_maintenance as job


class MaintenanceArgumentTests(unittest.TestCase):
    def test_defaults(self):
        args = job.parse_args([])
        self.assertEqual((args.tables, args.retention_hours, args.retain_last, args.orphan_hours,
                          args.dry_run, args.remove_orphans), (None, 24, 5, 72, False, False))

    def test_repeatable_tables(self):
        args = job.parse_args(["--table", "iceberg.silver.encounters",
                               "--table", "iceberg.bronze.stream_events_raw"])
        self.assertEqual(args.tables, ["iceberg.silver.encounters", "iceberg.bronze.stream_events_raw"])

    def test_rejects_unsafe_values(self):
        for bad in (["--table", "iceberg.silver.x; DROP TABLE y"], ["--table", "other.silver.x"],
                    ["--retention-hours", "0"], ["--retain-last", "0"],
                    ["--orphan-hours", "12"], ["--retention-hours", "96", "--orphan-hours", "72"]):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                job.parse_args(bad)

    def test_maintain_validates_before_touching_spark(self):
        for kwargs in (dict(table="iceberg.gold.x'--"), dict(table="iceberg.gold.ok", orphan_hours=6),
                       dict(table="iceberg.gold.ok", retain_last=0)):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                job.maintain(None, **kwargs)


if __name__ == "__main__":
    unittest.main()
