"""Discharges for visits that an earlier producer run left open."""

import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone

from generators.stream_generator import close_visits
from generators.stream_generator.event_models import SCHEMA_VERSION, SOURCE

NOW = datetime(2026, 12, 11, 1, 30, tzinfo=timezone.utc)
LINE = "ES261205123013-000000005\tPS261205123013-00000005\tICU"


class DischargeTests(unittest.TestCase):
    def test_one_discharge_per_line_in_the_shared_envelope(self):
        (key, value), = close_visits.discharges([LINE + "\n", "\n"], NOW)
        event = json.loads(value)
        self.assertEqual(key, "PS261205123013-00000005")
        self.assertEqual(event["event_type"], "DISCHARGE")
        self.assertEqual(event["event_time"], "2026-12-11T01:30:00.000Z")
        self.assertEqual((event["source"], event["version"]), (SOURCE, SCHEMA_VERSION))
        self.assertEqual(event["payload"], {"patient_id": "PS261205123013-00000005",
                                            "encounter_id": "ES261205123013-000000005",
                                            "department": "ICU"})

    def test_event_id_depends_only_on_the_encounter(self):
        first = json.loads(next(close_visits.discharges([LINE], NOW))[1])
        later = json.loads(next(close_visits.discharges([LINE], datetime(2027, 1, 1, tzinfo=timezone.utc)))[1])
        other = json.loads(next(close_visits.discharges([LINE.replace("05\t", "06\t", 1)], NOW))[1])
        self.assertEqual(first["event_id"], later["event_id"])
        self.assertNotEqual(first["event_id"], other["event_id"])

    def test_malformed_lines_fail_loudly(self):
        for line in ("ES1-1\tPS1-1", "ES1-1\t\tICU", "ES1-1\tPS1-1\tMORGUE"):
            with self.assertRaises(ValueError):
                list(close_visits.discharges([line], NOW))

    def test_dry_run_prints_events(self):
        out = io.StringIO()
        stdin = sys.stdin
        sys.stdin = io.StringIO(LINE + "\n")
        try:
            with redirect_stdout(out):
                self.assertEqual(close_visits.main(["--dry-run"]), 0)
        finally:
            sys.stdin = stdin
        self.assertEqual(json.loads(out.getvalue())["event_type"], "DISCHARGE")


if __name__ == "__main__":
    unittest.main()
