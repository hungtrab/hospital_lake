from datetime import datetime, timezone

import pytest

from dashboard.hospital import demo_api
from spark.common import mongo


class FakeCursor(list):
    def sort(self, keys):
        for key, direction in reversed(keys):
            super().sort(key=lambda d: d.get(key), reverse=direction < 0)
        return self

    def limit(self, n):
        return FakeCursor(self[:n])


class FakeCollection:
    """Enough of a pymongo collection for upserts with $setOnInsert, find and aggregate."""
    name = "events"

    def __init__(self):
        self.docs = {}

    def bulk_write(self, operations, ordered=False):
        upserted = 0
        for op in operations:
            doc_id = op._filter["_id"]
            if doc_id not in self.docs:
                self.docs[doc_id] = dict(op._doc["$setOnInsert"])
                upserted += 1
        return type("Result", (), {"upserted_count": upserted})()

    def find(self, query):
        return FakeCursor(d for d in self.docs.values() if all(d.get(k) == v for k, v in query.items()))

    def aggregate(self, pipeline, maxTimeMS=None):
        self.last_pipeline, self.last_max_time = pipeline, maxTimeMS
        return [{"_id": "ADMISSION", "events": 2, "at": datetime(2026, 12, 1, tzinfo=timezone.utc)},
                {"_id": "LAB_RESULT", "events": 1, "extra": {"a": 1}}]


def accepted(event_id, event_time, **extra):
    return dict(event_id=event_id, event_type="ADMISSION", event_time=event_time, source="hospital-simulator",
                version=1, patient_id="P1", encounter_id="E1", department="ICU", is_abnormal=None,
                payload='{"room_id": "ICU-01", "doctor_id": "D7", "wait_seconds": 30}', topic="hospital.events",
                partition=2, offset=41, **extra)


def test_event_document_keys_on_event_id_and_parses_payload():
    doc = mongo.event_document(accepted("ev-1", datetime(2026, 12, 1, 8, 0)))
    assert doc["_id"] == "ev-1"
    assert doc["event_time"].tzinfo == timezone.utc  # naive Spark timestamps are UTC
    assert doc["payload"] == {"room_id": "ICU-01", "doctor_id": "D7", "wait_seconds": 30}
    assert doc["kafka"] == {"topic": "hospital.events", "partition": 2, "offset": 41}


def test_unparseable_payload_is_kept_not_dropped():
    row = accepted("ev-2", datetime(2026, 12, 1, 8, 0))
    row["payload"] = "{not json"
    assert mongo.event_document(row)["payload"] == {"_unparsed": "{not json"}


def test_rewriting_the_same_events_creates_no_second_document():
    collection = FakeCollection()
    docs = [mongo.event_document(accepted(f"ev-{i}", datetime(2026, 12, 1, 8, i))) for i in range(3)]
    assert mongo.write_documents(collection, docs, batch_size=2) == 3
    first_stored_at = collection.docs["ev-0"]["stored_at"]
    assert mongo.write_documents(collection, docs) == 0  # replayed micro-batch or second backfill
    assert len(collection.docs) == 3
    assert collection.docs["ev-0"]["stored_at"] == first_stored_at


def test_journey_is_time_ordered_and_shaped_for_the_website():
    collection = FakeCollection()
    mongo.write_documents(collection, [mongo.event_document(accepted("late", datetime(2026, 12, 1, 9, 0))),
                                       mongo.event_document(accepted("early", datetime(2026, 12, 1, 8, 0)))])
    rows = mongo.journey(collection, "E1")
    assert [r["event_id"] for r in rows] == ["early", "late"]
    assert rows[0]["event_time"] == "2026-12-01T08:00:00Z"
    assert (rows[0]["room"], rows[0]["doctor"], rows[0]["wait_seconds"], rows[0]["nurse"]) == ("ICU-01", "D7", "30", None)
    assert mongo.journey(collection, "other") == []


def test_settings_need_a_password_once_mongo_is_configured(monkeypatch):
    for name in ("MONGO_URL", "MONGO_USER", "MONGO_PASSWORD", "MONGO_WRITER_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    assert mongo.settings("writer") is None  # not configured: stream runs without MongoDB
    monkeypatch.setenv("MONGO_URL", "mongodb://mongodb:27017")
    with pytest.raises(ValueError, match="MONGO_WRITER_PASSWORD"):
        mongo.settings("writer")
    monkeypatch.setenv("MONGO_WRITER_PASSWORD", "secret")
    assert mongo.settings("writer")["user"] == "hospital_writer"


@pytest.mark.parametrize("text", [
    '[{"$group": {"_id": "$event_type", "n": {"$sum": 1}}}]',
    '{"event_type": "ADMISSION"}',
])
def test_console_accepts_read_pipelines(text):
    assert demo_api.check_mongo_pipeline(text)


@pytest.mark.parametrize("text, message", [
    ('[{"$out": "copy"}]', "not allowed"),
    ('[{"$merge": {"into": "x"}}]', "not allowed"),
    ('[{"$lookup": {"from": "system.users"}}]', "not allowed"),
    ('[{"$match": {"$where": "sleep(1000)"}}]', r"\$where is not allowed"),
    ('[{"$group": {"_id": null, "x": {"$accumulator": {}}}}]', r"\$accumulator is not allowed"),
    ('db.events.drop()', "JSON"),
    ('[]', "list of stages"),
])
def test_console_rejects_writes_and_server_side_code(text, message):
    with pytest.raises(ValueError, match=message):
        demo_api.check_mongo_pipeline(text)


def test_console_caps_rows_and_returns_plain_json():
    collection = FakeCollection()
    app = type("App", (), {"mongo_events": lambda self: collection})()
    result = demo_api.run_sql(app, {"engine": "mongodb", "sql": '[{"$sort": {"events": -1}}]'})
    assert result["engine"] == "mongodb"
    assert result["columns"] == ["_id", "events", "at", "extra"]
    assert result["rows"][0] == ["ADMISSION", 2, "2026-12-01T00:00:00Z", None]
    assert collection.last_pipeline[-1] == {"$limit": demo_api.MAX_ROWS + 1}
    assert collection.last_max_time == 20000


def test_console_reports_missing_mongo():
    app = type("App", (), {"mongo_events": lambda self: None})()
    with pytest.raises(ValueError, match="not configured"):
        demo_api.run_sql(app, {"engine": "mongodb", "sql": '{"event_type": "ADMISSION"}'})
