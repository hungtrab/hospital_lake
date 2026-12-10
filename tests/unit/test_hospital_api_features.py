"""Website API: update schedule, patient record query, and the long-stay assistant inputs."""
import unittest
from datetime import datetime, timezone
from pathlib import Path

import yaml

from dashboard.hospital import server

ROOT = Path(__file__).resolve().parents[2]


def bare_app(**attributes):
    """An Application without its producer thread, tokens or state directory."""
    app = server.Application.__new__(server.Application)
    app.cached = lambda key, loader, ttl=15: loader()
    for name, value in attributes.items():
        setattr(app, name, value)
    return app


class ScheduleTests(unittest.TestCase):
    def test_trigger_seconds(self):
        self.assertEqual(server.trigger_seconds("10 seconds"), 10)
        self.assertEqual(server.trigger_seconds("2 minutes"), 120)
        self.assertIsNone(server.trigger_seconds("soon"))

    def test_next_hourly_run(self):
        before = datetime(2026, 12, 11, 3, 6, 59, tzinfo=timezone.utc)
        at = datetime(2026, 12, 11, 3, 7, tzinfo=timezone.utc)
        self.assertEqual(server.next_hourly_run("7 * * * *", before), at)
        self.assertEqual(server.next_hourly_run("7 * * * *", at), datetime(2026, 12, 11, 4, 7, tzinfo=timezone.utc))
        self.assertIsNone(server.next_hourly_run("*/5 * * * *", at))

    def test_api_schedule_matches_the_cronjob(self):
        documents = [d for d in yaml.safe_load_all((ROOT / "infra/k8s/gke/web.yaml").read_text()) if d]
        cron = next(d for d in documents if d["kind"] == "CronJob" and d["metadata"]["name"] == "live-daily-gold")
        api = next(d for d in documents if d["kind"] == "Deployment" and d["metadata"]["name"] == "hospital-api")
        env = {item["name"]: item.get("value") for container in api["spec"]["template"]["spec"]["containers"]
               for item in container.get("env", [])}
        self.assertEqual(env["LIVE_GOLD_SCHEDULE"], cron["spec"]["schedule"])

    def test_freshness_expects_the_next_micro_batch(self):
        class ClickHouse:
            def rows(self, sql):
                if "published_snapshots" in sql:
                    return [{"published_at": "2026-12-11 03:00:00.000000"}]
                return [{"batch_duration_seconds": 25.0}]

        app = bare_app(clickhouse=ClickHouse(), sql=lambda sql: [["2026-12-11T02:07:30Z"]])
        items = {item["key"]: item for item in server.Application.freshness(app)["items"]}
        # A batch that took 25 s delays the next one past the 10 s trigger.
        self.assertEqual(items["speed"]["next"], "2026-12-11T03:00:25+00:00")
        self.assertEqual(items["batch_gold"]["last"], "2026-12-11T02:07:30Z")
        self.assertIsNone(items["batch_gold"]["next"])
        self.assertEqual(items["live_gold"]["cadence"], "hourly")


class PatientRecordTests(unittest.TestCase):
    def setUp(self):
        self.queries = []

    def record(self, patient_id, rows):
        app = bare_app(sql=lambda sql: self.queries.append(sql) or rows)
        return server.Application.patient_record(app, patient_id)

    def test_batch_code_reads_only_the_batch_history(self):
        data = self.record(" p00000005 ", [["batch", "E1", "icu", "ICU", "2026-01-01T00:00:00Z",
                                            "2026-01-03T00:00:00Z", "discharged", "Synthetic Name", "F", 1990]])
        self.assertEqual((data["patient_id"], data["source"]), ("P00000005", "batch"))
        self.assertEqual(data["person"], {"full_name": "Synthetic Name", "gender": "F", "birth_year": 1990})
        self.assertEqual(data["visits"][0]["status"], "discharged")
        sql = self.queries[0]
        self.assertIn("FROM iceberg.silver.encounters WHERE TRUE AND patient_id = 'P00000005'", sql)
        self.assertIn("WHERE FALSE AND patient_id = 'P00000005' AND encounter_id IS NOT NULL", sql)

    def test_live_code_reads_only_the_event_ledger(self):
        data = self.record("P-BM-20261205-W6528", [["live", "E-BM-20261205-W6528", "inpatient", "SURGERY",
                                                    "2026-12-05T12:58:47Z", None, "inpatient", None, None, None]])
        self.assertEqual(data["source"], "live")
        self.assertIn("full_name", data["person"])   # synthetic identity derived from the code
        self.assertIn("WHERE TRUE AND patient_id = 'P-BM-20261205-W6528' AND encounter_id", self.queries[0])
        self.assertIn("FROM iceberg.silver.encounters WHERE FALSE", self.queries[0])

    def test_unknown_code_has_no_person(self):
        self.assertEqual(self.record("P-BM-NOBODY", [])["person"], None)

    def test_codes_are_validated_before_sql(self):
        for value in ("P1' OR '1'='1", "", "x" * 65, "P1;DROP"):
            with self.assertRaises(ValueError, msg=value):
                self.record(value, [])
        self.assertEqual(self.queries, [])


class AssistantInputTests(unittest.TestCase):
    FEATURES = {"categorical": [{"name": "gender", "labels": ["F", "M"], "size": 3}], "numeric": []}

    def test_valid_inputs_and_missing_numbers(self):
        record = server.assistant_record({"encounter_type": "icu", "department": "ICU", "gender": "F",
                                          "age": "70", "spo2": " "}, self.FEATURES)
        self.assertEqual((record["age"], record["spo2"], record["gender"]), (70.0, None, "F"))
        self.assertEqual(server.assistant_record({"encounter_type": "emergency", "department": "EMERGENCY"},
                                                 self.FEATURES)["gender"], "UNKNOWN")

    def test_invalid_inputs_fail(self):
        base = {"encounter_type": "inpatient", "department": "SURGERY"}
        for change in ({"encounter_type": "outpatient"}, {"department": "ONCOLOGY"}, {"gender": "X"},
                       {"age": "abc"}, {"age": "200"}, {"temperature": "nan"}, {"lab_GLU": "inf"}, {"spo2": "101"}):
            with self.assertRaises(ValueError, msg=change):
                server.assistant_record({**base, **change}, self.FEATURES)


if __name__ == "__main__":
    unittest.main()
