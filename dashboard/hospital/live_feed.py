"""What is happening now: the newest hospital events and the path of one event through the pipeline.

The feed reads the MongoDB event store (index on event_time, or on event_type
and event_time), which holds every event the speed layer accepted, with its
Kafka position and the time Spark stored it. Without MongoDB it falls back to
the Silver event ledger through Trino, with fewer details.

The trace of one event answers "where is it now": Kafka (topic, partition,
offset, broker time), Bronze (ingested at), Silver ledger (present), MongoDB
(stored at) and the first ClickHouse snapshot published after that.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import re

from generators.identity import full_name

EVENT_TYPES = ('PATIENT_REGISTERED', 'VITAL_MEASUREMENT', 'CONSULTATION_STARTED', 'LAB_RESULT', 'ADMISSION',
               'BED_ASSIGNED', 'TRANSFER', 'SURGERY_STARTED', 'SURGERY_COMPLETED', 'BED_RELEASED', 'DISCHARGE',
               'OUTPATIENT_COMPLETED', 'MEDICATION_ORDER')
DEPARTMENTS = ('ICU', 'CARDIOLOGY', 'INTERNAL_MEDICINE', 'SURGERY', 'EMERGENCY')
# Payload fields the page turns into a sentence.
DETAIL_FIELDS = ('specialty', 'room_id', 'doctor_id', 'nurse_id', 'wait_seconds', 'consultation_seconds',
                 'bed_id', 'from_bed_id', 'to_bed_id', 'from_department', 'encounter_type', 'test_name',
                 'result_value', 'unit', 'reference_low', 'reference_high', 'operating_room', 'planned_minutes',
                 'age_years', 'condition_group', 'diagnosis_label', 'heart_rate', 'spo2', 'temperature')
LIMIT = 40
EVENT_ID = re.compile(r'[A-Za-z0-9_-]{1,120}')


def _iso(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        value = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')
    return str(value)


def _time(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace('Z', '+00:00'))


def _filters(params):
    event_type, department = params.get('type', ''), params.get('department', '')
    if event_type and event_type not in EVENT_TYPES:
        raise ValueError('Loại sự kiện không hợp lệ.')
    if department and department not in DEPARTMENTS:
        raise ValueError('Khoa không hợp lệ.')
    return event_type, department


def _item(doc):
    payload = doc.get('payload') or {}
    patient = doc.get('patient_id')
    return dict(event_id=doc.get('_id') or doc.get('event_id'), event_type=doc.get('event_type'),
                event_time=_iso(doc.get('event_time')), stored_at=_iso(doc.get('stored_at')),
                patient_id=patient, name=full_name(patient) if patient else None,
                encounter_id=doc.get('encounter_id'), department=doc.get('department'),
                is_abnormal=doc.get('is_abnormal'),
                details={k: payload[k] for k in DETAIL_FIELDS if payload.get(k) is not None})


def from_mongo(events, params, limit=LIMIT):
    """Newest accepted events, newest first; discharges carry the length of stay."""
    event_type, department = _filters(params)
    query = {}
    if event_type:
        query['event_type'] = event_type
    if department:
        query['department'] = department
    # Only event_time is indexed: adding _id to the sort would read the whole collection every time.
    docs = list(events.find(query).sort([('event_time', -1)]).limit(limit).max_time_ms(5000))
    docs.sort(key=lambda doc: (doc['event_time'], doc['_id']), reverse=True)
    items = [_item(doc) for doc in docs]
    discharged = [i['encounter_id'] for i in items if i['event_type'] == 'DISCHARGE' and i['encounter_id']]
    if discharged:
        admitted = {doc['encounter_id']: doc['event_time'] for doc in events.find(
            {'encounter_id': {'$in': discharged}, 'event_type': 'ADMISSION'},
            {'encounter_id': 1, 'event_time': 1}).max_time_ms(5000)}
        for item in items:
            if item['event_type'] == 'DISCHARGE' and item['encounter_id'] in admitted:
                stay = _time(item['event_time']) - _time(admitted[item['encounter_id']])
                item['details']['stay_hours'] = round(stay.total_seconds() / 3600, 1)
    return items


def from_trino(sql, params, limit=LIMIT):
    """Fallback without MongoDB: the Silver event ledger of the last day (no payload details)."""
    event_type, department = _filters(params)
    since = (datetime.now(timezone.utc) - timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S')
    where = [f"event_time >= TIMESTAMP '{since} UTC'"]
    if event_type:
        where.append(f"event_type = '{event_type}'")
    if department:
        where.append(f"department = '{department}'")
    rows = sql(f"""SELECT event_id, event_type, to_iso8601(event_time), patient_id, encounter_id, department,
        is_abnormal FROM iceberg.silver.realtime_events WHERE {' AND '.join(where)}
        ORDER BY event_time DESC, event_id DESC LIMIT {int(limit)}""")
    return [_item(dict(event_id=r[0], event_type=r[1], event_time=r[2], patient_id=r[3], encounter_id=r[4],
                       department=r[5], is_abnormal=r[6])) for r in rows]


def rate(events, minutes=30, now=None):
    """Accepted events per minute over the last `minutes` complete minutes (index on event_time).

    A minute is complete once the stream has stored an event of a later minute: the minute
    in progress, and the ones the next micro-batches still have to write, would read too low."""
    now = (now or datetime.now(timezone.utc)).replace(second=0, microsecond=0)
    newest = events.find_one({}, {'event_time': 1}, sort=[('event_time', -1)])
    if newest is not None:
        now = min(now, _time(newest['event_time']).replace(second=0, microsecond=0))
    start = now - timedelta(minutes=minutes)
    rows = events.aggregate([
        {'$match': {'event_time': {'$gte': start, '$lt': now}}},
        {'$group': {'_id': {'$dateToString': {'format': '%Y-%m-%dT%H:%M', 'date': '$event_time'}}, 'n': {'$sum': 1}}},
    ], maxTimeMS=5000)
    counts = {row['_id']: row['n'] for row in rows}
    minutes_ = [start + timedelta(minutes=i) for i in range(minutes)]
    return [dict(minute=_iso(m), events=counts.get(m.strftime('%Y-%m-%dT%H:%M'), 0)) for m in minutes_]


def trace(event_id, *, mongo, sql, clickhouse):
    """Where one event is now. Each step: key, done, at (ISO time or None) and extra facts."""
    if not EVENT_ID.fullmatch(event_id or ''):
        raise ValueError('Mã sự kiện không hợp lệ.')
    doc = mongo.find_one({'_id': event_id}) if mongo is not None else None
    if doc is None:
        raise ValueError('Chưa tìm thấy sự kiện này trong kho sự kiện.')
    happened = _time(doc['event_time'])
    kafka = doc.get('kafka') or {}
    steps = [dict(key='event', done=True, at=_iso(happened), event_type=doc.get('event_type'))]
    bronze = None
    try:
        where = f"_event_id = '{event_id}'"
        if isinstance(kafka.get('partition'), int) and isinstance(kafka.get('offset'), int):
            where += f" AND _kafka_partition = {kafka['partition']} AND _kafka_offset = {kafka['offset']}"
        rows = sql(f"""SELECT to_iso8601(_kafka_timestamp), to_iso8601(_ingested_at)
            FROM iceberg.bronze.stream_events_raw WHERE {where} LIMIT 1""")
        bronze = rows[0] if rows else None
    except Exception:  # noqa: BLE001 - one unavailable layer leaves its step unknown
        bronze = False
    steps.append(dict(key='kafka', done=bool(kafka), at=bronze[0] if bronze else None,
                      topic=kafka.get('topic'), partition=kafka.get('partition'), offset=kafka.get('offset')))
    steps.append(dict(key='bronze', done=bool(bronze), at=bronze[1] if bronze else None,
                      unknown=bronze is False))
    silver = None
    try:
        low = (happened - timedelta(seconds=1)).strftime('%Y-%m-%d %H:%M:%S.%f')
        high = (happened + timedelta(seconds=1)).strftime('%Y-%m-%d %H:%M:%S.%f')
        silver = bool(sql(f"""SELECT count(*) FROM iceberg.silver.realtime_events WHERE event_id = '{event_id}'
            AND event_time BETWEEN TIMESTAMP '{low} UTC' AND TIMESTAMP '{high} UTC'""")[0][0])
    except Exception:  # noqa: BLE001
        silver = None
    steps.append(dict(key='silver', done=bool(silver), at=None, unknown=silver is None))
    stored = doc.get('stored_at')
    steps.append(dict(key='mongo', done=stored is not None, at=_iso(stored)))
    published = None
    if stored is not None:
        try:
            since = _time(stored).strftime('%Y-%m-%d %H:%M:%S.%f')
            row = clickhouse.rows(f"""SELECT min(published_at) AS published_at FROM hospital.published_snapshots
                WHERE published_at >= toDateTime64('{since}', 6, 'UTC')""")
            value = row[0]['published_at'] if row else None
            published = None if not value or str(value).startswith('1970') else _iso(_time(str(value).replace(' ', 'T')))
        except Exception:  # noqa: BLE001
            published = None
    steps.append(dict(key='dashboard', done=published is not None, at=published))
    for step in steps:
        step['after_seconds'] = (round((_time(step['at']) - happened).total_seconds(), 1)
                                 if step.get('at') else None)
    return dict(event=_item(doc), steps=steps)
