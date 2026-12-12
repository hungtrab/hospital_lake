"""Website API: update schedule, patient record query, and the long-stay assistant inputs."""
import unittest
import unittest.mock
from datetime import datetime, timezone
from pathlib import Path

import yaml

from dashboard.hospital import server

ROOT = Path(__file__).resolve().parents[2]


def bare_app(**attributes):
    """An Application without its producer thread, tokens or state directory."""
    app = server.Application.__new__(server.Application)
    app.cached = lambda key, loader, ttl=15, stale=False: loader()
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

    def test_next_daily_run(self):
        at = datetime(2026, 12, 12, 1, 17, tzinfo=timezone.utc)
        self.assertEqual(server.next_daily_run("17 1 * * *", datetime(2026, 12, 12, 1, 16, tzinfo=timezone.utc)), at)
        self.assertEqual(server.next_daily_run("17 1 * * *", at), datetime(2026, 12, 13, 1, 17, tzinfo=timezone.utc))
        self.assertIsNone(server.next_daily_run("7 * * * *", at))

    def test_api_nightly_schedule_matches_the_scheduled_spark_application(self):
        nightly = yaml.safe_load((ROOT / "infra/k8s/spark/nightly-recompute.yaml").read_text())
        documents = [d for d in yaml.safe_load_all((ROOT / "infra/k8s/gke/web.yaml").read_text()) if d]
        api = next(d for d in documents if d["kind"] == "Deployment" and d["metadata"]["name"] == "hospital-api")
        env = {item["name"]: item.get("value") for container in api["spec"]["template"]["spec"]["containers"]
               for item in container.get("env", [])}
        self.assertEqual(env["NIGHTLY_SCHEDULE"], nightly["spec"]["schedule"])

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
        for key in ("batch_gold", "model"):
            self.assertEqual(items[key]["cadence"], "nightly")
            self.assertEqual(items[key]["schedule"], "17 1 * * *")
            self.assertTrue(items[key]["next"].endswith("T01:17:00+00:00"))
        self.assertEqual(items["live_gold"]["cadence"], "hourly")


class PatientRecordTests(unittest.TestCase):
    def setUp(self):
        self.queries = []

    def record(self, patient_id, rows):
        app = bare_app(sql=lambda sql: self.queries.append(sql) or rows)
        return server.Application.patient_record(app, patient_id)

    def test_batch_history_excludes_the_stream_part_of_silver(self):
        # The nightly recompute adds live visits to silver.encounters; the record shows them once, as live.
        sql = (ROOT / "sql/trino/patient_record.sql").read_text()
        batch = sql[sql.index("batch AS ("):sql.index("live AS (")]
        self.assertIn("coalesce(_source, 'batch') = 'batch'", batch)

    def test_batch_code_reads_the_batch_history_and_the_live_ledger(self):
        data = self.record(" p00000005 ", [["batch", "E1", "icu", "ICU", "2026-01-01T00:00:00Z",
                                            "2026-01-03T00:00:00Z", "discharged", "Synthetic Name", "F", 1990]])
        self.assertEqual((data["patient_id"], data["source"]), ("P00000005", "batch"))
        self.assertEqual(data["person"], {"full_name": "Synthetic Name", "gender": "F", "birth_year": 1990})
        self.assertEqual(data["visits"][0]["status"], "discharged")
        sql = self.queries[0]
        self.assertIn("FROM iceberg.silver.encounters WHERE TRUE AND patient_id = 'P00000005'", sql)
        self.assertIn("WHERE TRUE AND patient_id = 'P00000005' AND encounter_id IS NOT NULL", sql)
        self.assertIn("'handed_over'", sql)

    def test_live_code_reads_only_the_event_ledger(self):
        data = self.record("P-BM-20261205-W6528", [["live", "E-BM-20261205-W6528", "inpatient", "SURGERY",
                                                    "2026-12-05T12:58:47Z", None, "inpatient", None, None, None]])
        self.assertEqual(data["source"], "live")
        self.assertIn("full_name", data["person"])   # synthetic identity derived from the code
        self.assertIn("WHERE TRUE AND patient_id = 'P-BM-20261205-W6528' AND encounter_id", self.queries[0])
        self.assertIn("FROM iceberg.silver.encounters WHERE FALSE", self.queries[0])

    def mongo(self, docs):
        class Cursor(list):
            def sort(self, keys): return Cursor(sorted(self, key=lambda d: (d["event_time"], d["_id"])))
            def limit(self, n): return Cursor(self[:n])
        class Collection:
            def find(self, query):
                return Cursor(d for d in docs if d["patient_id"] == query["patient_id"] and d.get("encounter_id"))
        return lambda: Collection()

    def test_handed_over_patient_reads_live_visits_from_mongodb(self):
        from datetime import datetime, timezone
        at = lambda h: datetime(2026, 12, 11, h, tzinfo=timezone.utc)
        docs = [dict(_id="HO-E7-01", event_type="ADMISSION", event_time=at(7), patient_id="P00000007",
                     encounter_id="E7", department="ICU"),
                dict(_id="HO-E7-02", event_type="BED_ASSIGNED", event_time=at(7), patient_id="P00000007",
                     encounter_id="E7", department="ICU"),
                dict(_id="X-01", event_type="ADMISSION", event_time=at(8), patient_id="P-OTHER",
                     encounter_id="E9", department="ICU")]
        app = bare_app(sql=lambda sql: self.queries.append(sql) or [
            ["batch", "E7", "icu", "ICU", "2026-08-30T10:00:00Z", None, "open", "Synthetic Name", "F", 1950]],
            mongo_events=self.mongo(docs))
        data = server.Application.patient_record(app, "P00000007")
        self.assertEqual([(v["source"], v["status"]) for v in data["visits"]],
                         [("live", "inpatient"), ("batch", "handed_over")])
        self.assertEqual(data["visits"][0]["encounter_type"], "icu")
        self.assertIn("WHERE FALSE AND patient_id = 'P00000007' AND encounter_id", self.queries[0])

    def test_live_code_needs_no_trino_when_mongodb_answers(self):
        from datetime import datetime, timezone
        docs = [dict(_id="V-01", event_type="CONSULTATION_STARTED", patient_id="P-BM-1", encounter_id="E-BM-1",
                     event_time=datetime(2026, 12, 11, 7, tzinfo=timezone.utc), department=None)]
        app = bare_app(sql=lambda sql: self.fail("Trino was queried"), mongo_events=self.mongo(docs))
        data = server.Application.patient_record(app, "P-BM-1")
        self.assertEqual(data["visits"][0]["status"], "consulting")
        self.assertIn("full_name", data["person"])

    def test_unknown_code_has_no_person(self):
        self.assertEqual(self.record("P-BM-NOBODY", [])["person"], None)

    def test_codes_are_validated_before_sql(self):
        for value in ("P1' OR '1'='1", "", "x" * 65, "P1;DROP"):
            with self.assertRaises(ValueError, msg=value):
                self.record(value, [])
        self.assertEqual(self.queries, [])


class AssistantInputTests(unittest.TestCase):
    FEATURES = {"categorical": [{"name": "gender", "labels": ["F", "M"], "size": 3}], "numeric": []}
    BASE = {"encounter_type": "inpatient", "department": "SURGERY"}

    def test_facts_known_at_admission(self):
        record = server.assistant_record({**self.BASE, "gender": "F", "age": "70", "urgent": "true",
                                          "diagnosis_code": " i21.4 "}, self.FEATURES)
        self.assertEqual(record, dict(encounter_type="inpatient", department="SURGERY", gender="F", age=70.0,
                                      urgent=True, diagnosis_code="I21"))
        self.assertIs(server.assistant_record({**self.BASE, "urgent": "false"}, self.FEATURES)["urgent"], False)

    def test_missing_facts_stay_unknown(self):
        record = server.assistant_record({**self.BASE, "age": " ", "diagnosis_code": "", "urgent": ""}, self.FEATURES)
        self.assertEqual((record["gender"], record["age"], record["urgent"], record["diagnosis_code"]),
                         ("UNKNOWN", None, None, None))

    def test_facts_replaced_by_an_average_are_listed(self):
        model = {"diagnosis_rates": {"overall": 0.4, "codes": {"I21": 0.8}}}
        facts = dict(age=70.0, urgent=False, diagnosis_code="I21")
        self.assertEqual(server.averaged_facts(model, facts), [])
        self.assertEqual(server.averaged_facts(model, dict(facts, age=None, diagnosis_code=None)), ["age", "diagnosis_code"])
        self.assertEqual(server.averaged_facts(model, dict(facts, diagnosis_code="Z99")), ["diagnosis_code"])

    def test_invalid_inputs_fail(self):
        # Emergency visits that go home are not in the training data.
        for change in ({"encounter_type": "emergency"}, {"encounter_type": "outpatient"}, {"department": "X"},
                       {"gender": "Z"}, {"age": "abc"}, {"age": "nan"}, {"age": "200"}, {"urgent": "yes"},
                       {"diagnosis_code": "heart"}, {"diagnosis_code": "I"}, {"diagnosis_code": "<b>"}):
            with self.subTest(change), self.assertRaises(ValueError):
                server.assistant_record({**self.BASE, **change}, self.FEATURES)


if __name__ == "__main__":
    unittest.main()


class PatientListTests(unittest.TestCase):
    def test_returning_legacy_patient_keeps_the_legacy_name(self):
        queries = []
        def sql(text):
            queries.append(text)
            if 'silver.patients' in text:
                return [["P00000007", "Legacy Name", "F", 1950]]
            return [["P00000007", "E-BM-1", "ICU", "ADMISSION", "2026-12-11T07:00:00Z", "inpatient"],
                    ["P-BM-2", "E-BM-2", "ICU", "ADMISSION", "2026-12-11T07:00:00Z", "inpatient"]]
        app = bare_app(sql=sql)
        items = server.Application.patients(app, {"q": "E-BM"})
        items = items["items"] if isinstance(items, dict) else items
        self.assertEqual(items[0]["full_name"], "Legacy Name")
        self.assertNotEqual(items[1]["full_name"], "Legacy Name")
        self.assertIn("patient_id IN ('P00000007')", queries[-1])

    def test_empty_mongodb_answer_for_a_live_code_falls_back_to_trino(self):
        class Empty:
            def find(self, query):
                class Cursor(list):
                    def sort(self, keys): return self
                    def limit(self, n): return self
                return Cursor()
        queries = []
        app = bare_app(sql=lambda s: queries.append(s) or [], mongo_events=lambda: Empty())
        server.Application.patient_record(app, "P-BM-1")
        self.assertIn("WHERE TRUE AND patient_id = 'P-BM-1' AND encounter_id", queries[0])


class SurgeryTests(unittest.TestCase):
    def test_operations_in_progress_come_first_with_their_room(self):
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        docs = [dict(_id="A-1", event_type="SURGERY_STARTED", encounter_id="E-A", patient_id="P-A",
                     event_time=now - timedelta(hours=3), payload=dict(operating_room="OR-02", planned_minutes=60)),
                dict(_id="A-2", event_type="SURGERY_COMPLETED", encounter_id="E-A", patient_id="P-A",
                     event_time=now - timedelta(hours=2), payload=dict(operating_room="OR-02")),
                dict(_id="B-1", event_type="SURGERY_STARTED", encounter_id="E-B", patient_id="P-B",
                     event_time=now - timedelta(minutes=30), payload=dict(operating_room="OR-07", planned_minutes=90))]
        class Cursor(list):
            def sort(self, keys): return Cursor(sorted(self, key=lambda d: (d["event_time"], d["_id"])))
        class Collection:
            def find(self, query):
                return Cursor(d for d in docs if d["event_type"] in query["event_type"]["$in"]
                              and query["event_time"]["$gte"] <= d["event_time"] <= query["event_time"]["$lte"])
        app = bare_app(mongo_events=lambda: Collection(), sql=lambda s: self.fail("Trino was queried"))
        data = server.Application.surgeries(app)
        self.assertEqual([(i["operating_room"], i["status"]) for i in data["items"]],
                         [("OR-07", "in_progress"), ("OR-02", "completed")])
        self.assertEqual(data["source"], "mongodb")


class MongoFallbackTests(unittest.TestCase):
    def test_a_failed_mongodb_is_skipped_for_a_while_then_retried(self):
        calls = []
        app = bare_app(mongo_config={"database": "hospital"}, _mongo=None)
        def connect(config, timeout_ms):
            calls.append(1); raise ConnectionError("down")
        with unittest.mock.patch.object(server.mongo_store, "connect", connect), \
             unittest.mock.patch.object(server.time, "monotonic", side_effect=[100, 100, 101, 101, 131, 131]):
            for _ in range(3):
                try:
                    server.Application.mongo_events(app)
                except ConnectionError:
                    server.Application.mongo_failed(app)
        self.assertEqual(len(calls), 2)  # first call, skipped call, retry after 30 s

    def test_empty_surgery_answer_is_checked_with_trino_and_overdue_is_not_running(self):
        from datetime import datetime, timedelta, timezone
        from spark.common import mongo
        now = datetime.now(timezone.utc)
        docs = [dict(_id="O-1", event_type="SURGERY_STARTED", encounter_id="E-O", patient_id="P-O",
                     event_time=now - timedelta(hours=5), payload=dict(operating_room="OR-01", planned_minutes=60))]
        class Cursor(list):
            def sort(self, keys): return self
        class Collection:
            def find(self, query): return Cursor(docs)
        self.assertEqual(mongo.surgeries(Collection(), now - timedelta(hours=12), now)[0]["status"], "overdue")
        class Empty:
            def find(self, query): return Cursor()
        queries = []
        app = bare_app(mongo_events=lambda: Empty(), sql=lambda s: queries.append(s) or [])
        self.assertEqual(server.Application.surgeries(app)["source"], "trino")
