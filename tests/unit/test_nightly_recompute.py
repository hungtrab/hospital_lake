"""Nightly recompute driver (spark/batch/nightly_recompute.py) and its schedule."""
import os
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import yaml

from spark.batch import nightly_recompute

ROOT = Path(__file__).resolve().parents[2]
GOLD_ENV = {"GOLD_BEDS_PER_1000_PATIENTS": "ICU=7.1,EMERGENCY=1.0,CARDIOLOGY=4.8,INTERNAL_MEDICINE=4.6,SURGERY=4.6"}


class Session:
    def __init__(self):
        self.stops = 0
        self.conf = mock.Mock()

    def stop(self):
        self.stops += 1


class DriverTests(unittest.TestCase):
    def run_driver(self, argv=(), silver=None, gold=None, ml=None, compact=None):
        calls, session = [], Session()

        def step(name, result):
            def call(*args, **kwargs):
                calls.append((name, kwargs.get("cutoff") or (getattr(args[1], "as_of", None) if len(args) > 1 else None)))
                if isinstance(result, Exception):
                    raise result
                return result
            return call

        with mock.patch.dict(os.environ, GOLD_ENV), \
                mock.patch.object(nightly_recompute, "create_session", return_value=session), \
                mock.patch.object(nightly_recompute, "run_silver", step("silver", silver or [])), \
                mock.patch.object(nightly_recompute, "run_gold", step("gold", gold or {})), \
                mock.patch.object(nightly_recompute, "run_ml", step("ml", ml or {})), \
                mock.patch.object(nightly_recompute, "run_compact", step("compact", compact or [])):
            code = nightly_recompute.main(list(argv))
        return code, calls, session

    def test_default_cutoff_is_midnight_utc(self):
        self.assertEqual(nightly_recompute.default_cutoff(datetime(2026, 12, 12, 1, 17, tzinfo=timezone.utc)),
                         datetime(2026, 12, 12, tzinfo=timezone.utc))
        self.assertEqual(nightly_recompute.default_cutoff(datetime(2026, 12, 12, 23, 59, tzinfo=timezone.utc)),
                         datetime(2026, 12, 12, tzinfo=timezone.utc))

    def test_steps_run_in_order_with_one_cutoff_and_stop_once(self):
        code, calls, session = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z"])
        self.assertEqual(code, 0)
        self.assertEqual([name for name, _ in calls], ["silver", "gold", "ml", "compact"])
        cutoff = datetime(2026, 12, 12, tzinfo=timezone.utc)
        self.assertEqual(calls[0][1], cutoff)
        self.assertEqual(calls[1][1], "2026-12-12T00:00:00Z")
        self.assertEqual(calls[2][1], datetime(2026, 12, 12))
        self.assertEqual(session.stops, 1)

    def test_empty_stream_night_still_recomputes_gold_and_model(self):
        empty = [dict(entity=name, output_rows=0, quarantine_rows=0) for name in ("patients", "encounters")]
        code, calls, _ = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z"], silver=empty)
        self.assertEqual((code, [name for name, _ in calls]), (0, ["silver", "gold", "ml", "compact"]))

    def test_failure_exits_nonzero_and_skips_later_steps(self):
        code, calls, session = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z"], gold=RuntimeError("boom"))
        self.assertNotEqual(code, 0)
        self.assertEqual([name for name, _ in calls], ["silver", "gold"])
        self.assertEqual(session.stops, 1)

    def test_gold_settings_are_checked_before_any_spark_work(self):
        session = Session()
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(nightly_recompute, "create_session", return_value=session) as create, \
                mock.patch.object(nightly_recompute, "run_silver") as silver:
            with self.assertRaises(SystemExit):
                nightly_recompute.main(["--cutoff", "2026-12-12T00:00:00Z"])
        create.assert_not_called()
        silver.assert_not_called()

    def test_skip_ml(self):
        _, calls, _ = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z", "--skip-ml"])
        self.assertEqual([name for name, _ in calls], ["silver", "gold", "compact"])

    def test_skip_compact(self):
        _, calls, _ = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z", "--skip-compact"])
        self.assertEqual([name for name, _ in calls], ["silver", "gold", "ml"])

    def test_failed_compaction_fails_the_run_after_the_recompute(self):
        code, calls, session = self.run_driver(["--cutoff", "2026-12-12T00:00:00Z"],
                                               compact=RuntimeError("rewrite changed rows"))
        self.assertEqual((code, [name for name, _ in calls]), (1, ["silver", "gold", "ml", "compact"]))
        self.assertEqual(session.stops, 1)

    def test_compaction_covers_the_append_only_stream_tables(self):
        from spark.batch import compact_tables
        self.assertEqual(set(compact_tables.STREAM_APPEND_TABLES),
                         {"iceberg.bronze.stream_events_raw", "iceberg.bronze.stream_events_quarantine",
                          "iceberg.silver.realtime_events", "iceberg.silver.realtime_rejected"})
        self.assertEqual(compact_tables.parse_args(["--live"]).tables, list(compact_tables.STREAM_APPEND_TABLES))
        with self.assertRaises(SystemExit):  # updated in place by the running stream
            compact_tables.parse_args(["--live", "--table", "iceberg.silver.realtime_encounters"])
        self.assertEqual(compact_tables.parse_args([]).tables, ["iceberg.bronze.stream_events_raw"])
        # Updated in place by the stream (MERGE ... UPDATE): rewriting it concurrently could conflict.
        self.assertNotIn("iceberg.silver.realtime_encounters", compact_tables.STREAM_APPEND_TABLES)

    def test_cutoff_needs_a_utc_offset_or_is_utc(self):
        self.assertEqual(nightly_recompute.parse_args(["--cutoff", "2026-12-12T00:00:00"]).cutoff,
                         datetime(2026, 12, 12, tzinfo=timezone.utc))
        self.assertEqual(nightly_recompute.parse_args(["--cutoff", "2026-12-12T07:00:00+07:00"]).cutoff,
                         datetime(2026, 12, 12, tzinfo=timezone.utc))


class ManifestTests(unittest.TestCase):
    def test_scheduled_spark_application(self):
        manifest = yaml.safe_load((ROOT / "infra/k8s/spark/nightly-recompute.yaml").read_text())
        spec = manifest["spec"]
        self.assertEqual(manifest["kind"], "ScheduledSparkApplication")
        self.assertEqual((spec["schedule"], spec["concurrencyPolicy"], spec["timeZone"]),
                         ("17 1 * * *", "Forbid", "Etc/UTC"))
        template = spec["template"]
        self.assertTrue(template["mainApplicationFile"].endswith("spark/batch/nightly_recompute.py"))
        self.assertEqual(template["executor"]["instances"], 2)
        self.assertEqual(template["restartPolicy"], {"type": "OnFailure", "onFailureRetries": 1,
                                                     "onFailureRetryInterval": 300,
                                                     "onSubmissionFailureRetries": 1,
                                                     "onSubmissionFailureRetryInterval": 60})


if __name__ == "__main__":
    unittest.main()
