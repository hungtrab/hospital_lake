"""Deterministic payload and serving-client failure contracts."""
import importlib.util
import json
import os
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

from spark.common.clickhouse import ClickHouse
from spark.streaming.realtime_aggregates import payload_values


class PayloadTests(unittest.TestCase):
    def test_known_alias_and_unknown_department(self):
        p = dict(patient_id="P1", encounter_id="E1", department=" ER ", encounter_type="emergency")
        self.assertEqual(payload_values(json.dumps(p), "ADMISSION", 1), ("P1", "E1", "EMERGENCY", False, None))
        p["department"] = "ER123"
        self.assertEqual(payload_values(json.dumps(p), "ADMISSION", 1)[-1], "UNKNOWN_DEPARTMENT")

    def test_invalid_envelope_payload_and_version(self):
        for payload in (None, "null", "{bad", "[]"):
            self.assertEqual(payload_values(payload, "ADMISSION", 1)[-1], "INVALID_PAYLOAD")
        self.assertEqual(payload_values('{}', "ADMISSION", 2)[-1], "UNSUPPORTED_VERSION")
        self.assertEqual(payload_values('{}', "ADMISSION", 1)[-1], "MISSING_PAYLOAD_ID")

    def test_lab_flag_computed_and_nonfinite_rejected(self):
        p = dict(patient_id="P1", encounter_id="E1", test_code="GLU", test_name="Glucose",
                 unit="mg/dL", result_value=200, reference_low=70, reference_high=99, is_abnormal=False)
        self.assertEqual(payload_values(json.dumps(p), "LAB_RESULT", 1)[3:], (True, None))
        for bad in (float('nan'), float('inf'), True, "200"):
            p['result_value'] = bad
            self.assertEqual(payload_values(json.dumps(p), "LAB_RESULT", 1)[-1], "INVALID_LAB_VALUE")


    def test_number_too_large_for_a_float_is_rejected_not_raised(self):
        # An integer of 400 digits is valid JSON; an exception here would stop both stream queries.
        huge = int("9" * 400)
        vital = dict(patient_id="P1", encounter_id="E1", heart_rate=huge, spo2=98, systolic_bp=120,
                     diastolic_bp=80, temperature=37.0)
        self.assertEqual(payload_values(json.dumps(vital), "VITAL_MEASUREMENT", 1)[-1], "INVALID_VITAL")
        lab = dict(patient_id="P1", encounter_id="E1", test_code="GLU", test_name="Glucose",
                   unit="mg/dL", result_value=huge, reference_low=70, reference_high=99)
        self.assertEqual(payload_values(json.dumps(lab), "LAB_RESULT", 1)[-1], "INVALID_LAB_VALUE")
        dose = dict(patient_id="P1", encounter_id="E1", drug_name="Paracetamol", dose=huge, dose_unit="mg", route="oral")
        self.assertEqual(payload_values(json.dumps(dose), "MEDICATION_ORDER", 1)[-1], "INVALID_MEDICATION")


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class EventAgeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]").appName("event-age-tests")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def reasons(self, *times):
        from spark.streaming.realtime_aggregates import validate_payload
        arrived = datetime(2026, 12, 12, 8, tzinfo=timezone.utc)
        payload = json.dumps(dict(patient_id="P1", encounter_id="E1", department="ICU", encounter_type="icu"))
        rows = [(i, "ADMISSION", when, arrived, payload, 1, None) for i, when in enumerate(times)]
        frame = self.spark.createDataFrame(
            rows, "n int, event_type string, event_time timestamp, timestamp timestamp, payload string, "
                  "version int, validation_error string")
        return [r.validation_error for r in validate_payload(frame).orderBy("n").collect()]

    def test_event_much_older_than_its_arrival_is_rejected(self):
        # Compared with the Kafka timestamp, so a replay of the topic gives the same answer.
        self.assertEqual(self.reasons(datetime(1900, 1, 1, tzinfo=timezone.utc),
                                      datetime(2025, 12, 11, tzinfo=timezone.utc),
                                      datetime(2025, 12, 14, tzinfo=timezone.utc),
                                      datetime(2026, 12, 12, 7, tzinfo=timezone.utc)),
                         ["EVENT_TIME_TOO_OLD", "EVENT_TIME_TOO_OLD", None, None])

    def test_age_limit_is_configurable_and_checked(self):
        with patch.dict(os.environ, STREAM_MAX_EVENT_AGE_DAYS="10"):
            self.assertEqual(self.reasons(datetime(2026, 11, 30, tzinfo=timezone.utc),
                                          datetime(2026, 12, 5, tzinfo=timezone.utc)), ["EVENT_TIME_TOO_OLD", None])
        with patch.dict(os.environ, STREAM_MAX_EVENT_AGE_DAYS="0"), self.assertRaises(ValueError):
            self.reasons(datetime(2026, 12, 5, tzinfo=timezone.utc))


class ClickHouseClientTests(unittest.TestCase):
    def test_chunks_and_naive_utc_serialization(self):
        client = ClickHouse(password="synthetic")
        with patch.object(client, "execute") as execute:
            client.insert("lab_snapshots", (dict(snapshot_version=1, window_start=datetime(2026, 1, 1), abnormal_labs=1)
                for _ in range(1001)))
        self.assertEqual(execute.call_count, 2)
        self.assertEqual(len(execute.call_args_list[0].args[1].splitlines()), 1000)
        self.assertIn(b'2026-01-01 00:00:00.000000', execute.call_args.args[1])

    def test_retry_exhaustion_is_failure(self):
        client = ClickHouse(password="synthetic", retries=2)
        with patch('urllib.request.urlopen', side_effect=TimeoutError), patch('time.sleep'), self.assertRaises(TimeoutError):
            client.execute('SELECT 1')
        with self.assertRaises(ValueError):
            ClickHouse(password="synthetic", retries=0)


if __name__ == '__main__':
    unittest.main()
