"""MongoDB event store: one document per accepted stream event, keyed by event_id.

Iceberg stays the source of truth. MongoDB keeps the same events as documents so
that the events of one patient or one visit can be read with an index lookup
instead of a lakehouse scan. Writes are upserts with $setOnInsert on _id =
event_id, so a replayed micro-batch or a repeated backfill never creates a second
document and never changes the first one.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
import urllib.parse

COLLECTION = "events"
INDEXES = (
    [("encounter_id", 1), ("event_time", 1)],
    [("patient_id", 1), ("event_time", 1)],
    [("event_type", 1), ("event_time", 1)],
    [("event_time", 1)],
)
# Fields of the event payload that the website shows in a journey.
JOURNEY_FIELDS = ("specialty", "room_id", "doctor_id", "nurse_id", "wait_seconds", "age_years",
                  "condition_group", "diagnosis_code", "diagnosis_label")


def settings(role: str) -> dict | None:
    """Connection settings for role 'writer' (Spark) or 'reader' (website); None when not configured."""
    url = os.environ.get("MONGO_URL", "").strip()
    if not url:
        return None
    if role not in ("writer", "reader"):
        raise ValueError("role must be writer or reader")
    user = os.environ.get("MONGO_USER") or f"hospital_{role}"
    password = os.environ.get("MONGO_PASSWORD") or os.environ.get(f"MONGO_{role.upper()}_PASSWORD", "")
    if not password:
        raise ValueError(f"MONGO_{role.upper()}_PASSWORD must be set when MONGO_URL is set")
    return dict(url=url, user=user, password=password, database=os.environ.get("MONGO_DATABASE", "hospital"))


def connect(config: dict, timeout_ms: int = 5000):
    from pymongo import MongoClient
    parts = urllib.parse.urlsplit(config["url"])
    if parts.scheme != "mongodb" or not parts.hostname:
        raise ValueError("MONGO_URL must look like mongodb://host:27017")
    return MongoClient(config["url"], username=config["user"], password=config["password"],
                       authSource=config["database"], serverSelectionTimeoutMS=timeout_ms,
                       connectTimeoutMS=timeout_ms, socketTimeoutMS=4 * timeout_ms, retryWrites=True,
                       tz_aware=True)


def _utc(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return value


def event_document(row: dict) -> dict:
    """Build the stored document from one accepted event row (stream frame or backfill)."""
    payload = row.get("payload")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            payload = {"_unparsed": payload}
    document = {
        "_id": row["event_id"],
        "event_type": row.get("event_type"),
        "event_time": _utc(row.get("event_time")),
        "source": row.get("source"),
        "version": row.get("version"),
        "patient_id": row.get("patient_id"),
        "encounter_id": row.get("encounter_id"),
        "department": row.get("department"),
        "is_abnormal": row.get("is_abnormal"),
        "payload": payload if isinstance(payload, dict) else None,
    }
    if row.get("topic") is not None:
        document["kafka"] = {"topic": row["topic"], "partition": row.get("partition"), "offset": row.get("offset")}
    return document


def write_documents(collection, documents, *, batch_size: int = 500) -> int:
    """Insert documents that are not stored yet; return the number of new documents."""
    from pymongo import UpdateOne
    inserted, pending = 0, []
    stored_at = datetime.now(timezone.utc)

    def flush():
        nonlocal inserted
        if pending:
            result = collection.bulk_write(pending, ordered=False)
            inserted += result.upserted_count
            pending.clear()

    for document in documents:
        pending.append(UpdateOne({"_id": document["_id"]},
                                 {"$setOnInsert": dict(document, stored_at=stored_at)}, upsert=True))
        if len(pending) >= batch_size:
            flush()
    flush()
    return inserted


def ensure_indexes(collection) -> None:
    for keys in INDEXES:
        collection.create_index(keys)


def write_partition(rows, config: dict) -> None:
    """Spark foreachPartition target: each executor writes its own rows."""
    client = connect(config)
    try:
        write_documents(client[config["database"]][COLLECTION], (event_document(r.asDict()) for r in rows))
    finally:
        client.close()


EVENT_COLUMNS = ("event_id", "event_type", "event_time", "source", "version", "patient_id", "encounter_id",
                 "department", "is_abnormal", "payload", "topic", "partition", "offset")


def write_frame(frame, config: dict) -> None:
    """Write an accepted-event DataFrame from the executors; columns missing in frame are skipped."""
    columns = [c for c in EVENT_COLUMNS if c in frame.columns]
    frame.select(*columns).foreachPartition(lambda rows: write_partition(rows, config))


def journey(collection, encounter_id: str, limit: int = 100) -> list[dict]:
    """Events of one visit in time order, in the shape the website timeline expects."""
    rows = []
    for doc in collection.find({"encounter_id": encounter_id}).sort([("event_time", 1), ("_id", 1)]).limit(limit):
        payload = doc.get("payload") or {}
        event_time = doc.get("event_time")
        row = dict(event_id=doc["_id"], event_type=doc.get("event_type"),
                   event_time=event_time.isoformat().replace("+00:00", "Z") if isinstance(event_time, datetime) else event_time,
                   department=doc.get("department"), is_abnormal=doc.get("is_abnormal"))
        for name in JOURNEY_FIELDS:
            value = payload.get(name)
            row[{"room_id": "room", "doctor_id": "doctor", "nurse_id": "nurse"}.get(name, name)] = (
                None if value is None else str(value))
        rows.append(row)
    return rows


def _iso(value):
    return value.isoformat().replace("+00:00", "Z") if isinstance(value, datetime) else value


def patient_visits(collection, patient_id: str, limit: int = 5000) -> list[dict]:
    """Live visits of one patient from the indexed events, with the rules of
    sql/trino/patient_record.sql (CTE ``live``), newest first."""
    visits: dict = {}
    for doc in (collection.find({"patient_id": patient_id, "encounter_id": {"$ne": None}})
                .sort([("event_time", 1), ("_id", 1)]).limit(limit)):
        visit = visits.setdefault(doc["encounter_id"], {"types": set(), "department": None,
                                                        "started": doc.get("event_time"), "ended": None})
        kind = doc.get("event_type")
        visit["types"].add(kind)
        if doc.get("department"):
            visit["department"] = doc["department"]
        if kind in ("DISCHARGE", "OUTPATIENT_COMPLETED"):
            visit["ended"] = doc.get("event_time")
    rows = []
    for encounter, visit in visits.items():
        types, department = visit["types"], visit["department"]
        encounter_type = ("outpatient" if "ADMISSION" not in types else
                          "icu" if department == "ICU" else "emergency" if department == "EMERGENCY" else "inpatient")
        status = next((state for kind, state in (("DISCHARGE", "discharged"), ("ADMISSION", "inpatient"),
                                                 ("OUTPATIENT_COMPLETED", "completed"),
                                                 ("CONSULTATION_STARTED", "consulting")) if kind in types), "waiting")
        rows.append(dict(source="live", encounter_id=encounter, encounter_type=encounter_type, department=department,
                         started=_iso(visit["started"]), ended=_iso(visit["ended"]), status=status))
    return sorted(rows, key=lambda r: (r["started"] or ""), reverse=True)


def surgeries(collection, since: datetime, now: datetime) -> list[dict]:
    """Operations started since ``since`` with their state at ``now`` (in_progress, overdue or completed)."""
    visits: dict = {}
    for doc in (collection.find({"event_type": {"$in": ["SURGERY_STARTED", "SURGERY_COMPLETED"]},
                                 "event_time": {"$gte": since, "$lte": now}})
                .sort([("event_time", 1), ("_id", 1)])):
        payload = doc.get("payload") or {}
        visit = visits.setdefault(doc["encounter_id"], {"encounter_id": doc["encounter_id"],
                                                        "patient_id": doc.get("patient_id")})
        if doc.get("event_type") == "SURGERY_STARTED":
            visit.update(operating_room=payload.get("operating_room"), started=_iso(doc.get("event_time")),
                         planned_minutes=payload.get("planned_minutes"), ended=None)
        else:
            visit["ended"] = _iso(doc.get("event_time"))
    def state(visit):
        if visit.get("ended"):
            return "completed"
        # A lost or rejected completion must not keep a room busy for 12 hours:
        # one hour past the planned end, the operation is reported as overdue.
        started = datetime.fromisoformat(visit["started"].replace("Z", "+00:00"))
        planned = (visit.get("planned_minutes") or 240) + 60
        return "in_progress" if now <= started + timedelta(minutes=planned) else "overdue"
    rows = [dict(v, status=state(v)) for v in visits.values() if "started" in v]
    return sorted(rows, key=lambda r: (r["status"] != "in_progress", r["operating_room"] or ""))
