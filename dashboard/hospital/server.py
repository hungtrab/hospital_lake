"""Hospital demo API and persistent daily producer; analytics come from Trino/ClickHouse."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import math
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import re
import secrets
import threading
import time
from urllib.parse import parse_qs, urlsplit

from generators.identity import identity
from generators.stream_generator import manual_visits
from generators.stream_generator.daily_service import LOCAL, service_from_environment
from dashboard.hospital import data_issues, demo_api, live_feed
from dashboard.hospital.room_map import WARD_LABELS, snapshot
from spark.common.clickhouse import ClickHouse
from spark.common import mongo as mongo_store
from spark.common.icd10 import category
from spark.common.normalization import CANONICAL_DEPARTMENTS
from spark.common.trino import query
from spark.ml import mlp_export
from spark.ml.los_mlp import ADMISSION_TYPES

ROOT = Path(__file__).resolve().parents[2]
LOG = logging.getLogger(__name__)
DAY_SQL = "CAST(at_timezone(event_time, 'Asia/Ho_Chi_Minh') AS DATE)"


def utc_stamp(value):
    """A Trino timestamp literal (without zone) of an aware datetime, in UTC."""
    return value.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')



# Batch generator patient IDs (silver.encounters); every other ID is a live visit.
BATCH_PATIENT = re.compile(r'P[0-9]{1,12}')
MONGO_RETRY_SECONDS = 30


def started_at(value):
    """Sort key for ISO times from Trino (fractional seconds) and MongoDB (none)."""
    if not value:
        return datetime.min.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(value.replace('Z', '+00:00'))
AGE_LIMITS = (0, 110)
URGENCY = {'': None, 'true': True, 'false': False}


def trigger_seconds(text):
    """Seconds of a Spark processing-time trigger such as '10 seconds' or '1 minute', or None."""
    match = re.fullmatch(r'\s*([0-9]+)\s*(seconds?|minutes?)\s*', text or '')
    if not match:
        return None
    return int(match[1]) * (60 if match[2].startswith('minute') else 1)


def next_hourly_run(schedule, now):
    """Next start of an hourly cron schedule 'M * * * *' after now, or None for other schedules."""
    match = re.fullmatch(r'([0-5]?[0-9]) \* \* \* \*', (schedule or '').strip())
    if not match:
        return None
    start = now.replace(minute=int(match[1]), second=0, microsecond=0)
    return start if start > now else start + timedelta(hours=1)


def next_daily_run(schedule, now):
    """Next start of a daily cron schedule 'M H * * *' (UTC) after now, or None for other schedules."""
    match = re.fullmatch(r'([0-5]?[0-9]) ([01]?[0-9]|2[0-3]) \* \* \*', (schedule or '').strip())
    if not match:
        return None
    start = now.replace(hour=int(match[2]), minute=int(match[1]), second=0, microsecond=0)
    return start if start > now else start + timedelta(days=1)


def assistant_record(params, features):
    """Validated facts of an admission for the long-stay assistant; facts not entered stay None."""
    kind = params.get('encounter_type', '')
    if kind not in ADMISSION_TYPES:
        raise ValueError('Loại lượt điều trị không hợp lệ.')
    department = params.get('department', '')
    if department not in CANONICAL_DEPARTMENTS:
        raise ValueError('Khoa không hợp lệ.')
    gender = params.get('gender') or 'UNKNOWN'
    genders = next((column['labels'] for column in features['categorical'] if column['name'] == 'gender'), [])
    if gender != 'UNKNOWN' and gender not in genders:
        raise ValueError('Giới tính không hợp lệ.')
    raw, age = (params.get('age') or '').strip(), None
    if raw:
        try:
            age = float(raw)
        except ValueError:
            raise ValueError('Giá trị số không hợp lệ.') from None
        if not math.isfinite(age) or not AGE_LIMITS[0] <= age <= AGE_LIMITS[1]:
            raise ValueError('Giá trị số nằm ngoài khoảng cho phép.')
    urgent = params.get('urgent') or ''
    if urgent not in URGENCY:
        raise ValueError('Hình thức nhập viện không hợp lệ.')
    diagnosis = (params.get('diagnosis_code') or '').strip()
    if diagnosis and category(diagnosis) is None:
        raise ValueError('Mã chẩn đoán không hợp lệ. Ví dụ mã đúng: I21 hoặc I21.4.')
    return dict(encounter_type=kind, department=department, gender=gender, age=age, urgent=URGENCY[urgent],
                diagnosis_code=category(diagnosis))


def averaged_facts(model, record):
    """Facts the model replaces by an average: not entered, or a diagnosis the training data does not have."""
    names = [name for name in ('age', 'urgent', 'diagnosis_code') if record[name] is None]
    code = record['diagnosis_code']
    if code and code not in model.get('diagnosis_rates', {}).get('codes', {}):
        names.append('diagnosis_code')
    return names


ROOM_EVENTS = ['CONSULTATION_STARTED','OUTPATIENT_COMPLETED','ADMISSION','BED_ASSIGNED','BED_RELEASED','TRANSFER','DISCHARGE']
ROOM_PRIORITY = {'DISCHARGE':8,'OUTPATIENT_COMPLETED':7,'TRANSFER':6,'BED_ASSIGNED':5,'BED_RELEASED':4,'ADMISSION':3}
BED_STAY_EVENTS = ['ADMISSION','BED_ASSIGNED','TRANSFER','DISCHARGE']
LONGEST_CONSULTATION = timedelta(hours=1)


def open_visits(events, now):
    """Encounters that can occupy a place now: a bed stay without a discharge, or a consultation
    of the last hour that is not completed. Finished visits never leave the database."""
    stays = [row['_id'] for row in events.aggregate([
        {'$match': {'event_type': {'$in': BED_STAY_EVENTS}, 'encounter_id': {'$ne': None}, 'event_time': {'$lte': now}}},
        {'$group': {'_id': '$encounter_id', 'closed': {'$max': {'$eq': ['$event_type', 'DISCHARGE']}}}},
        {'$match': {'closed': False}},
    ], allowDiskUse=True, maxTimeMS=20000)]
    recent = {'$gt': now - LONGEST_CONSULTATION, '$lte': now}
    started, completed = (set(events.distinct('encounter_id', {'event_type': kind, 'event_time': recent}, maxTimeMS=20000))
                          for kind in ('CONSULTATION_STARTED', 'OUTPATIENT_COMPLETED'))
    return sorted((set(stays) | (started - completed)) - {None})


def room_rows(events, now=None):
    """Current location per open encounter from the MongoDB event store.

    Same rules as sql/trino/live_room_occupancy.sql: the last location event of an
    encounter wins (ties broken by event priority), closed encounters are skipped and
    a consultation only counts while it is still running. The store keeps every event
    ever made, so only the events of the open encounters are read.
    """
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    last, closed = {}, set()
    fields = {'encounter_id': 1, 'patient_id': 1, 'event_type': 1, 'event_time': 1, 'department': 1,
              **{f'payload.{name}': 1 for name in ('room_id', 'bed_id', 'to_bed_id', 'specialty', 'doctor_id',
                                                   'consultation_seconds')}}
    for doc in events.find({'encounter_id': {'$in': open_visits(events, now)}, 'event_type': {'$in': ROOM_EVENTS},
                            'event_time': {'$lte': now}}, fields).max_time_ms(20000):
        encounter, kind = doc['encounter_id'], doc['event_type']
        if kind in ('DISCHARGE', 'OUTPATIENT_COMPLETED'):
            closed.add(encounter)
        order = (doc['event_time'], ROOM_PRIORITY.get(kind, 1), doc['_id'])
        if encounter not in last or order > last[encounter][0]:
            last[encounter] = (order, doc)
    rows = []
    for encounter, (_, e) in last.items():
        if encounter in closed:
            continue
        when, kind, payload = e['event_time'].replace(tzinfo=None), e['event_type'], e.get('payload') or {}
        if kind == 'CONSULTATION_STARTED':
            try:
                seconds = int(payload.get('consultation_seconds'))
            except (TypeError, ValueError):
                continue
            if not 1 <= seconds <= LONGEST_CONSULTATION.total_seconds() or (now - when).total_seconds() >= seconds:
                continue
        elif kind not in ('BED_ASSIGNED', 'TRANSFER', 'ADMISSION'):
            continue
        bed = payload.get('to_bed_id') if kind == 'TRANSFER' else payload.get('bed_id')
        rows.append((encounter, e.get('patient_id'), kind, when.isoformat() + 'Z', e.get('department'),
                     payload.get('room_id'), bed, payload.get('specialty'), payload.get('doctor_id')))
    rows.sort(key=lambda r: (r[3], r[0]))
    return rows

class Application:
    def __init__(self):
        self.service_token = os.environ['HOSPITAL_SERVICE_TOKEN']
        self.admin_token = os.environ['HOSPITAL_ADMIN_TOKEN']
        if min(len(self.service_token),len(self.admin_token)) < 32:
            raise ValueError('API credentials must have at least 32 characters')
        state = Path(os.environ.get('HOSPITAL_STATE_DIR','/state'))
        state.mkdir(parents=True,exist_ok=True)
        self.lockfile = (state/'producer.lock').open('a')
        fcntl.flock(self.lockfile,fcntl.LOCK_EX|fcntl.LOCK_NB)
        self.daily = service_from_environment(state)
        self.trino = os.environ.get('TRINO_URL','http://trino:8080')
        self.clickhouse = ClickHouse(retries=1)
        self.mongo_config = mongo_store.settings('reader')
        self._mongo = None
        self.cache, self.cache_lock = {}, threading.Lock()
        self.refreshing, self.last_visit = set(), 0.0
        self.stop = threading.Event()
        self.producer_error = None
        self.thread = threading.Thread(target=self.produce,daemon=True)
        self.thread.start()

    def produce(self):
        producer = None
        try:
            while not self.stop.is_set():
                try:
                    if self.daily.enabled() or self.daily.pending_manual(limit=1):
                        if producer is None:
                            from kafka import KafkaProducer
                            producer = KafkaProducer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
                                                     acks='all', retries=5, max_block_ms=15000)
                        def send(key, body):
                            return producer.send(os.environ.get('KAFKA_TOPICS','hospital.events'),key=key.encode(),value=body).get(timeout=30)
                        self.daily.tick(send)
                    self.producer_error = None
                except Exception:
                    LOG.exception('daily producer tick failed; pending events retained')
                    self.producer_error = 'Gửi sự kiện chưa thành công; dữ liệu chờ vẫn được giữ để thử lại.'
                self.stop.wait(1)
        finally:
            if producer is not None:
                producer.close(timeout=10)

    def sql(self, sql):
        return query(self.trino,sql,timeout=25)

    def cached(self, key, loader, ttl=15, stale=False):
        """Memoize loader() for ttl seconds. With stale=True an expired value is returned at once
        and reloaded in the background, so a slow Trino query delays no reader once it has loaded."""
        with self.cache_lock:
            now=time.monotonic()
            if threading.current_thread().name != 'cache-warm':
                self.last_visit=now
            entry=self.cache.get(key)
            if entry and now-entry[0]<ttl:
                return entry[1]
            if entry and stale:
                if key not in self.refreshing:
                    self.refreshing.add(key)
                    threading.Thread(target=self._refresh,args=(key,loader),daemon=True).start()
                return entry[1]
        # Load outside the lock so one slow source (Trino, Prometheus) does not block the others.
        result=loader()
        with self.cache_lock:
            self.cache[key]=(time.monotonic(),result)
        return result

    def _refresh(self, key, loader):
        try:
            result=loader()
            with self.cache_lock:
                self.cache[key]=(time.monotonic(),result)
        except Exception:  # noqa: BLE001 - readers keep the previous value; the next read retries
            LOG.exception('background refresh of %s failed', key)
        finally:
            with self.cache_lock:
                self.refreshing.discard(key)

    def warm(self, interval=30, idle=1800):
        """Keep the slow Overview sources loaded so the page never waits for Trino: once at start,
        then while someone has opened a page in the last `idle` seconds (no Trino load when idle)."""
        first = True
        while first or not self.stop.wait(interval):
            if first or time.monotonic() - self.last_visit < idle:
                for name in ('today_counts', 'history', 'gold', 'gold_history', 'rooms', 'surgeries'):
                    try:
                        getattr(self, name)()
                    except Exception:  # noqa: BLE001 - a failed source is retried on the next round
                        LOG.exception('cache warm-up of %s failed', name)
            first = False

    def today_counts(self):
        """Today's ledger counts per Hanoi hour (Trino). Today's partition holds many small
        streaming files until compaction, so the query takes seconds: served stale-while-reloading."""
        def load():
            now=datetime.now(LOCAL)
            midnight=now.replace(hour=0,minute=0,second=0,microsecond=0)
            # A range on event_time prunes to today's partition (days(event_time)); a filter on
            # the Hanoi date expression would scan the whole ledger.
            rows=self.sql(f"""SELECT hour(at_timezone(event_time, 'Asia/Ho_Chi_Minh')), count_if(event_type='ADMISSION'),
                count_if(event_type='DISCHARGE'), count_if(event_type='LAB_RESULT'), count_if(event_type='LAB_RESULT' AND is_abnormal),
                count_if(event_type='PATIENT_REGISTERED' AND encounter_id IS NOT NULL), count_if(event_type='OUTPATIENT_COMPLETED')
                FROM iceberg.silver.realtime_events
                WHERE event_time >= TIMESTAMP '{utc_stamp(midnight)} UTC' AND event_time < TIMESTAMP '{utc_stamp(midnight+timedelta(days=1))} UTC'
                GROUP BY 1""")
            total=[sum(r[i] or 0 for r in rows) for i in range(1,7)]
            hours=[dict(arrivals=0,admissions=0) for _ in range(now.hour+1)]
            for r in rows:
                if r[0] is not None and r[0] < len(hours):
                    hours[r[0]]=dict(arrivals=r[5],admissions=r[1])
            active=self.sql("SELECT department,count(*) FROM iceberg.silver.realtime_encounters WHERE seen_admission AND event_type<>'DISCHARGE' GROUP BY department ORDER BY department")
            return dict(date=now.date().isoformat(),
                        today=dict(admissions=total[0],discharges=total[1],labs=total[2],abnormal_labs=total[3],arrivals=total[4],outpatients=total[5]),
                        hours=hours, departments=[dict(department=r[0],patients=r[1]) for r in active],
                        queried_at=datetime.now(timezone.utc).isoformat())
        result=self.cached('today-counts',load,ttl=60,stale=True)
        if result['date'] != datetime.now(LOCAL).date().isoformat():  # never show yesterday as today
            with self.cache_lock:
                self.cache.pop('today-counts', None)
            result=self.cached('today-counts',load,ttl=60,stale=True)
        return result

    def overview(self):
        """Speed-layer state from ClickHouse (fresh, sub-second) plus today's counts (Trino, cached)."""
        states=self.cached('state', lambda: self.clickhouse.rows('SELECT * FROM hospital.realtime_hospital_state'), ttl=5)
        return dict(self.today_counts(), state=states[0] if states else None)

    def visit_charts(self):
        now = datetime.now(LOCAL)
        def load():
            midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
            template = (ROOT/'sql/trino/live_visit_charts.sql').read_text()
            rows = self.sql(template.format(start_utc=utc_stamp(midnight), end_utc=utc_stamp(now)))
            hours = [dict(arrivals=0, admissions=0) for _ in range(now.hour + 1)]
            ages, conditions, waits = {}, {}, {}
            for kind, hour, age, condition, wait, count in rows:
                if kind == 'PATIENT_REGISTERED':
                    hours[hour]['arrivals'] += count
                    ages[age] = ages.get(age, 0) + count
                    conditions[condition] = conditions.get(condition, 0) + count
                elif kind == 'ADMISSION':
                    hours[hour]['admissions'] += count
                elif kind == 'CONSULTATION_STARTED':
                    waits[wait] = waits.get(wait, 0) + count
            return dict(as_of=now.isoformat(), hours=hours, ages=ages, conditions=conditions, waits=waits)
        return self.cached(('visit-charts',now.date()),load,ttl=90)

    def patients(self, filters=None):
        filters = filters or {}
        conditions = []
        term = filters.get('q', '').strip().lower()
        if len(term) > 120:
            raise ValueError('Mã tìm kiếm dài tối đa 120 ký tự.')
        if term:
            if term.startswith('bn-'):
                term = 'p-visit-' + term[3:]
            literal = term.replace("'", "''")
            conditions.append(f"(strpos(lower(patient_id), '{literal}')>0 OR strpos(lower(encounter_id), '{literal}')>0)")
        status = filters.get('status')
        if status:
            if status not in ('discharged','inpatient','completed','consulting','waiting'):
                raise ValueError('Trạng thái không hợp lệ.')
            conditions.append(f"status='{status}'")
        department = filters.get('department')
        if department == 'OUTPATIENT':
            conditions.append('department IS NULL')
        elif department:
            if department not in WARD_LABELS:
                raise ValueError('Khoa không hợp lệ.')
            conditions.append(f"department='{department}'")
        lab = filters.get('lab')
        if lab:
            lab_conditions = {'done':'labs>0', 'none':'labs=0', 'abnormal':'abnormal_labs>0',
                              'normal':'labs>0 AND abnormal_labs=0'}
            if lab not in lab_conditions:
                raise ValueError('Bộ lọc xét nghiệm không hợp lệ.')
            conditions.append(lab_conditions[lab])
        for key, operator in [('from','>='),('to','<=')]:
            if filters.get(key):
                try:
                    day = date.fromisoformat(filters[key]).isoformat()
                except ValueError:
                    raise ValueError('Ngày không hợp lệ.') from None
                if day != filters[key]:
                    raise ValueError('Ngày phải có dạng YYYY-MM-DD.')
                conditions.append(f"CAST(at_timezone(updated,'Asia/Ho_Chi_Minh') AS date) {operator} DATE '{day}'")
        if filters.get('from','') > filters.get('to','9999-12-31'):
            raise ValueError('Ngày kết thúc phải từ ngày bắt đầu trở đi.')
        paged = 'page' in filters
        page = filters.get('page','1')
        if not re.fullmatch(r'[1-9][0-9]{0,5}', page):
            raise ValueError('Trang không hợp lệ.')
        # All pages in one browse operation read the same Iceberg snapshot.
        as_of = filters.get('as_of') or datetime.now(timezone.utc).isoformat(timespec='milliseconds')
        try:
            timestamp = datetime.fromisoformat(as_of)
            if timestamp.tzinfo is None:
                raise ValueError
            timestamp = timestamp.astimezone(timezone.utc)
        except (ValueError, OverflowError):
            raise ValueError('Mốc tra cứu không hợp lệ.') from None
        as_of = timestamp.isoformat(timespec='milliseconds')
        as_sql = as_of[:23].replace('T',' ')
        version = f" FOR TIMESTAMP AS OF TIMESTAMP '{as_sql} UTC'" if paged else ''
        size = 25 if paged else 100
        where = ' AND '.join(conditions) or 'TRUE'

        def load():
            rows = self.sql(f"""WITH visits AS (
                SELECT max_by(patient_id,ROW(event_time,event_id)) patient_id, encounter_id,
                    max_by(department,ROW(event_time,event_id)) FILTER (WHERE department IS NOT NULL) department,
                    max_by(event_type,ROW(event_time,event_id)) last_event, max(event_time) updated,
                    count_if(event_type='LAB_RESULT') labs,
                    count_if(event_type='LAB_RESULT' AND is_abnormal) abnormal_labs,
                    CASE WHEN count_if(event_type='DISCHARGE')>0 THEN 'discharged'
                        WHEN count_if(event_type='ADMISSION')>0 THEN 'inpatient'
                        WHEN count_if(event_type='OUTPATIENT_COMPLETED')>0 THEN 'completed'
                        WHEN count_if(event_type='CONSULTATION_STARTED')>0 THEN 'consulting' ELSE 'waiting' END status
                FROM iceberg.silver.realtime_events{version} WHERE encounter_id IS NOT NULL GROUP BY encounter_id)
                SELECT patient_id,encounter_id,department,last_event,to_iso8601(updated),status
                FROM visits WHERE {where} ORDER BY updated DESC,encounter_id
                OFFSET {(int(page)-1)*size} ROWS LIMIT {size+int(paged)}""")
            keys = ['patient_id','encounter_id','department','last_event','event_time','status']
            items = [dict(zip(keys,row), **(identity(row[0]) if row[0] else {})) for row in rows[:size]]
            # Handed-over and returning legacy patients keep their legacy name.
            legacy = sorted({i['patient_id'] for i in items if BATCH_PATIENT.fullmatch(i['patient_id'] or '')})
            if legacy:
                names = {r[0]: r[1:] for r in self.sql("SELECT patient_id, full_name, gender, birth_year "
                         "FROM iceberg.silver.patients WHERE patient_id IN ("
                         + ','.join(f"'{p}'" for p in legacy) + ")")}
                for item in items:
                    if item['patient_id'] in names:
                        item.update(zip(('full_name', 'gender', 'birth_year'), names[item['patient_id']]))
            return dict(items=items, more=len(rows)>size, as_of=as_of) if paged else items

        if not conditions and page == '1' and 'as_of' not in filters:
            return self.cached('patients-first' if paged else 'patients',load)
        return load()

    def mongo_failed(self):
        now = time.monotonic()
        if now >= getattr(self, '_mongo_down_until', 0):  # a skipped call does not extend the pause
            self._mongo_down_until = now + MONGO_RETRY_SECONDS

    def mongo_events(self):
        """The MongoDB events collection (read-only user), or None when MongoDB is not configured."""
        if not self.mongo_config:
            return None
        # After a failure, skip MongoDB for MONGO_RETRY_SECONDS instead of waiting
        # for its timeout on every request; the callers fall back to Trino.
        if time.monotonic() < getattr(self, '_mongo_down_until', 0):
            raise ConnectionError('MongoDB failed recently; using the lakehouse')
        if self._mongo is None:
            self._mongo = mongo_store.connect(self.mongo_config, timeout_ms=3000)
        return self._mongo[self.mongo_config['database']][mongo_store.COLLECTION]

    def timeline(self, encounter):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,120}',encounter):
            raise ValueError('Mã lượt khám không hợp lệ.')
        # One indexed lookup in the MongoDB event store; the lakehouse is the fallback.
        try:
            events = self.mongo_events()
            rows = mongo_store.journey(events, encounter) if events is not None else []
            if rows:
                return rows
        except Exception:  # noqa: BLE001 - MongoDB is a serving copy; Iceberg still answers
            self.mongo_failed()
            LOG.exception('MongoDB journey lookup failed; reading the lakehouse instead')
        rows=self.sql(f"""WITH events AS (SELECT * FROM iceberg.silver.realtime_events WHERE encounter_id='{encounter}'),
            payload AS (SELECT _event_id, json_extract(try(json_parse(from_utf8(raw_payload))), '$.payload') p
                FROM iceberg.bronze.stream_events_raw WHERE _event_id IN (SELECT event_id FROM events))
            SELECT e.event_id,e.event_type,to_iso8601(e.event_time),e.department,e.is_abnormal,
                arbitrary(json_extract_scalar(p,'$.specialty')),arbitrary(json_extract_scalar(p,'$.room_id')),
                arbitrary(json_extract_scalar(p,'$.doctor_id')),arbitrary(json_extract_scalar(p,'$.nurse_id')),
                arbitrary(json_extract_scalar(p,'$.wait_seconds')),arbitrary(json_extract_scalar(p,'$.age_years')),
                arbitrary(json_extract_scalar(p,'$.condition_group')), arbitrary(json_extract_scalar(p,'$.diagnosis_code')),
                arbitrary(json_extract_scalar(p,'$.diagnosis_label'))
            FROM events e LEFT JOIN payload ON e.event_id=_event_id GROUP BY 1,2,3,4,5 ORDER BY 3,1 LIMIT 100""")
        keys=['event_id','event_type','event_time','department','is_abnormal','specialty','room','doctor','nurse','wait_seconds','age_years','condition_group','diagnosis_code','diagnosis_label']
        return [dict(zip(keys,r)) for r in rows]

    def rooms(self):
        def load():
            # MongoDB answers in well under a second; the Trino query scans raw Bronze and is the fallback.
            try:
                events = self.mongo_events()
                if events is not None:
                    return snapshot(self.daily.profile, room_rows(events))
            except Exception:  # noqa: BLE001 - MongoDB is a serving copy; Iceberg still answers
                self.mongo_failed()
                LOG.exception('MongoDB room lookup failed; reading the lakehouse instead')
            sql = (ROOT/'sql/trino/live_room_occupancy.sql').read_text()
            return snapshot(self.daily.profile, self.sql(sql))
        return self.cached('rooms', load, stale=True)

    def surgeries(self):
        """Operations of the last 12 hours: which rooms are operating now (live layer)."""
        def load():
            now = datetime.now(timezone.utc)
            since = now - timedelta(hours=12)
            try:
                events = self.mongo_events()
                if events is not None:
                    items = mongo_store.surgeries(events, since, now)
                    if items:  # an empty answer may be MongoDB lagging: Trino checks
                        return dict(as_of=now.isoformat(), source='mongodb', items=items)
            except Exception:  # noqa: BLE001 - MongoDB is a serving copy; Iceberg still answers
                self.mongo_failed()
                LOG.exception('MongoDB surgery lookup failed; reading the lakehouse instead')
            # The ledger has no room column: the fallback lists the operations without rooms.
            rows = self.sql(f"""SELECT encounter_id, max(patient_id),
                to_iso8601(min(event_time) FILTER (WHERE event_type='SURGERY_STARTED')),
                to_iso8601(max(event_time) FILTER (WHERE event_type='SURGERY_COMPLETED'))
                FROM iceberg.silver.realtime_events
                WHERE event_type IN ('SURGERY_STARTED','SURGERY_COMPLETED')
                AND event_time >= from_iso8601_timestamp('{since.isoformat()}')
                GROUP BY encounter_id""")
            # Same overdue rule as MongoDB, with its default of 240 + 60 minutes.
            items = [dict(encounter_id=r[0], patient_id=r[1], operating_room=None, started=r[2],
                          planned_minutes=None, ended=r[3], status='completed' if r[3] else
                          'in_progress' if now <= started_at(r[2]) + timedelta(minutes=300) else 'overdue')
                     for r in rows if r[2]]
            items.sort(key=lambda r: (r['status'] != 'in_progress', r['started']))
            return dict(as_of=now.isoformat(), source='trino', items=items)
        return self.cached('surgeries', load, stale=True)

    def history(self):
        def load():
            since=datetime.now(LOCAL).replace(hour=0,minute=0,second=0,microsecond=0)-timedelta(days=13)
            # The handover's admissions are older, and what the sped-up demo sent is no real day.
            fast=''.join(f" AND NOT event_time BETWEEN TIMESTAMP '{utc_stamp(a)} UTC' AND TIMESTAMP '{utc_stamp(b)} UTC'"
                         for a,b in self.daily.fast_periods() if b>=since)
            rows=self.sql(f"""SELECT CAST({DAY_SQL} AS VARCHAR),count_if(event_type='ADMISSION' AND event_id NOT LIKE 'HO-%'),count_if(event_type='DISCHARGE')
                FROM iceberg.silver.realtime_events WHERE event_time >= TIMESTAMP '{utc_stamp(since)} UTC'{fast}
                GROUP BY 1 ORDER BY 1 DESC LIMIT 14""")
            days={r[0]:r for r in rows}
            try:  # Lambda: batch Gold answers the days it has computed, the live ledger the days after
                days.update({r[0]:r for r in self.sql(f"""SELECT CAST(date AS VARCHAR),sum(admissions),sum(discharges)
                    FROM iceberg.gold.department_daily_metrics WHERE date >= DATE '{since:%Y-%m-%d}' GROUP BY 1""")})
            except Exception:  # noqa: BLE001 - no batch run yet: the live days are still right
                LOG.exception('batch Gold unavailable for the 14-day chart')
            return [dict(date=d,admissions=days[d][1],discharges=days[d][2]) for d in sorted(days,reverse=True)[:14]]
        return self.cached('history',load,ttl=60,stale=True)

    def gold(self):
        """Batch layer: the Gold tables over every Bronze batch (Spark recomputes them)."""
        def load():
            departments=self.sql("""SELECT department, sum(admissions), sum(discharges),
                round(sum(avg_length_of_stay_hours*discharges)/nullif(sum(CASE WHEN avg_length_of_stay_hours IS NOT NULL THEN discharges END),0)/24,1)
                FROM iceberg.gold.department_daily_metrics GROUP BY department ORDER BY 2 DESC""")
            labs=self.sql("""SELECT test_name, sum(total_tests), sum(abnormal_tests),
                round(100e0*sum(abnormal_tests)/nullif(sum(total_tests),0),1)
                FROM iceberg.gold.lab_daily_metrics GROUP BY test_name ORDER BY 2 DESC""")
            first,last=self.sql("SELECT CAST(min(date) AS VARCHAR),CAST(max(date) AS VARCHAR) FROM iceberg.gold.department_daily_metrics")[0]
            try:  # Lambda serving view (sql/trino/views.sql): which layer answers which days
                layers=[dict(source=r[0],first_date=r[1],last_date=r[2],days=r[3],admissions=r[4]) for r in self.sql(
                    """SELECT source, CAST(min(date) AS VARCHAR), CAST(max(date) AS VARCHAR), count(DISTINCT date), sum(admissions)
                    FROM iceberg.gold.department_daily_unified GROUP BY source ORDER BY min(date)""")]
            except Exception:  # noqa: BLE001 - the view is created by make gke-gold / make trino-views
                LOG.exception('Lambda serving view unavailable')
                layers=None
            return dict(first_date=first,last_date=last,layers=layers,
                        departments=[dict(department=r[0],admissions=r[1],discharges=r[2],mean_stay_days=r[3]) for r in departments],
                        labs=[dict(test=r[0],tests=r[1],abnormal=r[2],abnormal_pct=r[3]) for r in labs],
                        queried_at=datetime.now(timezone.utc).isoformat())
        return self.cached('gold',load,ttl=600,stale=True)

    def gold_history(self):
        """Admissions and discharges per day and department since the first batch day, from the
        Lambda serving view: batch Gold up to its last day, live Gold after it (column source)."""
        def load():
            rows=self.sql("""SELECT CAST(date AS VARCHAR), department, admissions, discharges, source
                FROM iceberg.gold.department_daily_unified ORDER BY 1, 2""")
            return dict(rows=[[r[0],r[1],r[2] or 0,r[3] or 0,r[4]] for r in rows],
                        queried_at=datetime.now(timezone.utc).isoformat())
        return self.cached('gold-history',load,ttl=600,stale=True)

    def patient_record(self, patient_id):
        """Every visit of one patient: batch history (silver.encounters) and live visits (realtime_events).

        A legacy code reads both sources (handed-over and returning patients); a live code only the ledger."""
        patient_id = patient_id.strip().upper()
        if patient_id.startswith('BN-'):
            patient_id = 'P-VISIT-' + patient_id[3:]
        if not re.fullmatch(r'[A-Z0-9_-]{1,64}', patient_id):
            raise ValueError('Mã bệnh nhân không hợp lệ.')
        batch = bool(BATCH_PATIENT.fullmatch(patient_id))
        # Live visits come from one indexed MongoDB lookup; Trino scans the
        # event ledger only when MongoDB cannot answer.
        live = None
        try:
            events = self.mongo_events()
            live = mongo_store.patient_visits(events, patient_id) if events is not None else None
            if live == [] and not batch:
                live = None  # MongoDB may lag the ledger: let Trino answer a live code
            # A legacy code with no live visit keeps the MongoDB answer: most legacy
            # patients never come back, and scanning the ledger costs about 19 s.
        except Exception:  # noqa: BLE001 - MongoDB is a serving copy; Iceberg still answers
            self.mongo_failed()
            LOG.exception('MongoDB patient lookup failed; reading the lakehouse instead')
        rows = []
        if batch or live is None:
            sql = ((ROOT/'sql/trino/patient_record.sql').read_text().replace('{patient_id}', patient_id)
                   .replace('{batch}', 'TRUE' if batch else 'FALSE')
                   .replace('{live}', 'TRUE' if live is None else 'FALSE'))
            rows = self.sql(sql)
        keys = ['source', 'encounter_id', 'encounter_type', 'department', 'started', 'ended', 'status']
        visits = [dict(zip(keys, row[:7])) for row in rows]
        if live is not None:
            continued = {v['encounter_id'] for v in live}
            for visit in visits:
                if visit['status'] == 'open' and visit['encounter_id'] in continued:
                    visit['status'] = 'handed_over'
            visits = sorted(visits + live, key=lambda v: started_at(v['started']), reverse=True)[:200]
        person = dict(full_name=rows[0][7], gender=rows[0][8], birth_year=rows[0][9]) if batch and rows else None
        if not batch and visits:
            person = identity(patient_id)
        return dict(patient_id=patient_id, source='batch' if batch else 'live', person=person, visits=visits,
                    queried_at=datetime.now(timezone.utc).isoformat())

    def freshness(self):
        """When each serving table was last updated and when its next update is expected."""
        def snapshot_time(table):
            try:
                return self.sql(f'SELECT to_iso8601(max(committed_at)) FROM {table}')[0][0]
            except Exception:  # noqa: BLE001 - a missing table shows as never updated
                LOG.warning('freshness: no snapshot time for %s', table)
                return None

        def load():
            now = datetime.now(timezone.utc)
            trigger = trigger_seconds(os.environ.get('STREAM_TRIGGER', '10 seconds'))
            speed_last = speed_next = None
            try:
                row = self.clickhouse.rows('SELECT max(published_at) AS published_at FROM hospital.published_snapshots')[0]
                state = self.clickhouse.rows('SELECT batch_duration_seconds FROM hospital.realtime_hospital_state')
                speed_last = row['published_at']
                if speed_last and trigger:
                    published = datetime.fromisoformat(str(speed_last).replace(' ', 'T').replace('Z', '+00:00'))
                    if published.tzinfo is None:
                        published = published.replace(tzinfo=timezone.utc)
                    duration = float((state[0] if state else {}).get('batch_duration_seconds') or 0)
                    speed_next = (published + timedelta(seconds=max(trigger, duration))).isoformat()
                    speed_last = published.isoformat()
            except Exception:  # noqa: BLE001 - the panel shows the speed layer as unknown
                LOG.exception('freshness: speed layer state unavailable')
            schedule = os.environ.get('LIVE_GOLD_SCHEDULE', '7 * * * *')
            live_next = next_hourly_run(schedule, now)
            # ScheduledSparkApplication nightly-recompute: stream part of Silver, batch Gold, model.
            nightly = os.environ.get('NIGHTLY_SCHEDULE', '17 1 * * *')
            nightly_next = next_daily_run(nightly, now)
            nightly_next = nightly_next.isoformat() if nightly_next else None
            items = [
                dict(key='speed', last=speed_last, next=speed_next, cadence='stream', seconds=trigger),
                dict(key='live_gold', last=snapshot_time('iceberg.gold."live_department_daily_metrics$snapshots"'),
                     next=live_next.isoformat() if live_next else None, cadence='hourly', schedule=schedule),
                dict(key='batch_gold', last=snapshot_time('iceberg.gold."department_daily_metrics$snapshots"'),
                     next=nightly_next, cadence='nightly', schedule=nightly),
                dict(key='model', last=snapshot_time('iceberg.gold."los_risk_model$snapshots"'),
                     next=nightly_next, cadence='nightly', schedule=nightly),
            ]
            return dict(items=items, now=now.isoformat())
        return self.cached('freshness', load, ttl=10)

    def assistant_model(self):
        """The newest long-stay model run (spark/ml/los_mlp.py), weights included."""
        def load():
            rows = self.sql("""SELECT model_run_id, to_iso8601(trained_at), train_rows, test_rows, positive_rate,
                mlp_auc, mlp_accuracy, mlp_brier, baseline_auc, baseline_accuracy, baseline_brier, model_json
                FROM iceberg.gold.los_risk_model ORDER BY trained_at DESC LIMIT 1""")
            if not rows:
                raise ValueError('Chưa có mô hình. Hãy chạy make gke-ml.')
            row = rows[0]
            model = json.loads(row[11])
            card = dict(model_run_id=row[0], trained_at=row[1], train_rows=row[2], test_rows=row[3],
                        positive_rate=row[4], long_stay_hours=model['long_stay_hours'],
                        layers=model['network']['layers'],
                        metrics=dict(mlp=dict(auc=row[5], accuracy=row[6], brier=row[7]),
                                     baseline=dict(auc=row[8], accuracy=row[9], brier=row[10])),
                        genders=next(c['labels'] for c in model['features']['categorical'] if c['name'] == 'gender'))
            return model, card
        return self.cached('assistant-model', load, ttl=600)

    def assistant_predict(self, params):
        model, card = self.assistant_model()
        record = assistant_record(params, model['features'])
        result = mlp_export.predict(model, record)
        return dict(probability=result['probability'], baseline=result['baseline'],
                    imputed=averaged_facts(model, record),
                    model_run_id=card['model_run_id'], long_stay_hours=card['long_stay_hours'])

    def live_feed(self, params):
        """Newest hospital events as they reach the speed layer (dashboard/hospital/live_feed.py)."""
        key = 'live-feed:' + params.get('type', '') + ':' + params.get('department', '')
        def load():
            try:
                events = self.mongo_events()
                if events is not None:
                    return dict(items=live_feed.from_mongo(events, params), source='mongodb',
                                as_of=datetime.now(timezone.utc).isoformat())
            except ValueError:
                raise
            except Exception:  # noqa: BLE001 - MongoDB is a serving copy; the Silver ledger still answers
                self.mongo_failed()
                LOG.exception('live feed: MongoDB unavailable, reading the lakehouse')
            return dict(items=live_feed.from_trino(self.sql, params), source='trino',
                        as_of=datetime.now(timezone.utc).isoformat())
        return self.cached(key, load, ttl=2)

    def event_rate(self):
        """Events per minute over the last 30 minutes (MongoDB); empty without MongoDB."""
        def load():
            try:
                events = self.mongo_events()
                items = live_feed.rate(events) if events is not None else []
            except Exception:  # noqa: BLE001 - the sparkline is optional
                self.mongo_failed()
                LOG.exception('event rate: MongoDB unavailable')
                items = []
            return dict(items=items, as_of=datetime.now(timezone.utc).isoformat())
        return self.cached('event-rate', load, ttl=10)

    def event_trace(self, event_id):
        events = None
        try:
            events = self.mongo_events()
        except Exception:  # noqa: BLE001
            self.mongo_failed()
        return live_feed.trace(event_id, mongo=events, sql=self.sql, clickhouse=self.clickhouse)

    def data_issues(self):
        """Quarantined data a person must fix (dashboard/hospital/data_issues.py)."""
        return self.cached('data-issues', lambda: data_issues.collect(self.sql, log=LOG), ttl=60)

    def weekly(self):
        def load():
            today=datetime.now(LOCAL).date().isoformat()
            sql=(ROOT/'sql/trino/department_week_comparison.sql').read_text().strip().rstrip(';')
            sql=sql[sql.index('WITH totals'):].replace('WITH totals AS (',f"""WITH department_daily_metrics AS (
              SELECT CAST(date AS VARCHAR) AS date,department,admissions FROM iceberg.gold.live_department_daily_metrics),
              report_period AS (SELECT CAST(DATE '{today}' - INTERVAL '14' DAY AS VARCHAR) AS previous_start,
              CAST(DATE '{today}' - INTERVAL '7' DAY AS VARCHAR) AS current_start, '{today}' AS current_end), totals AS (""",1)
            rows=self.sql(sql)
            return [dict(zip(['department','previous_admissions','current_admissions','delta','change_pct'],r)) for r in rows]
        return self.cached('weekly',load)


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(35)

    def log_message(self, fmt, *args):
        LOG.info('%s %s',self.command,urlsplit(self.path).path)

    def reply(self, status, payload):
        body=json.dumps(payload,ensure_ascii=False,allow_nan=False).encode()
        self.send_response(status)
        self.send_header('Content-Type','application/json; charset=utf-8')
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.end_headers()
        self.wfile.write(body)

    def authorized(self, admin=False):
        app=self.server.app
        if not secrets.compare_digest(self.headers.get('X-Backend-Token','').encode(),app.service_token.encode()):
            self.reply(401,dict(error='Unauthorized'))
            return False
        if admin and not secrets.compare_digest(self.headers.get('X-Admin-Token','').encode(),app.admin_token.encode()):
            self.reply(403,dict(error='Khóa quản lý không đúng.'))
            return False
        return True

    def do_GET(self):
        path=urlsplit(self.path)
        if path.path=='/healthz':
            return self.reply(200,dict(status='ok'))
        if not self.authorized(): return
        app=self.server.app
        try:
            if path.path=='/api/status': result=dict(simulation=app.daily.status(),producer_error=app.producer_error,synthetic=True)
            elif path.path=='/api/overview':
                result=app.overview()
                if parse_qs(path.query).get('charts') == ['1']:
                    try:
                        charts=app.visit_charts()
                    except Exception:
                        LOG.exception('visit chart query failed')
                        charts=None
                    result=dict(result,charts=charts)
            elif path.path=='/api/manual': result=manual_visits.listing(app.daily)
            elif path.path=='/api/rooms': result=app.rooms()
            elif path.path=='/api/surgeries': result=app.surgeries()
            elif path.path=='/api/patients':
                params = parse_qs(path.query, max_num_fields=12)
                result=app.patients({k:v[0] for k,v in params.items()})
            elif path.path=='/api/history': result=app.history()
            elif path.path=='/api/weekly': result=app.weekly()
            elif path.path=='/api/gold': result=app.gold()
            elif path.path=='/api/timeline': result=app.timeline(parse_qs(path.query).get('encounter_id',[''])[0])
            elif path.path=='/api/patient-record': result=app.patient_record(parse_qs(path.query).get('patient_id',[''])[0])
            elif path.path=='/api/freshness': result=app.freshness()
            elif path.path=='/api/data-issues': result=app.data_issues()
            elif path.path=='/api/live-feed':
                params=parse_qs(path.query, max_num_fields=4)
                result=app.live_feed({k:v[0] for k,v in params.items() if k in ('type','department')})
            elif path.path=='/api/event-rate': result=app.event_rate()
            elif path.path=='/api/gold-history': result=app.gold_history()
            elif path.path=='/api/event-trace': result=app.event_trace(parse_qs(path.query).get('event_id',[''])[0])
            elif path.path=='/api/assistant/model': result=app.assistant_model()[1]
            elif path.path=='/api/assistant/predict':
                params=parse_qs(path.query, max_num_fields=20)
                result=app.assistant_predict({k:v[0] for k,v in params.items()})
            elif path.path=='/api/demo/storage': result=app.cached('demo-storage',lambda: demo_api.storage(app),ttl=60)
            elif path.path=='/api/demo/preview': result=demo_api.preview(app,parse_qs(path.query).get('table',[''])[0])
            elif path.path=='/api/demo/metrics': result=app.cached('demo-metrics',lambda: demo_api.metrics(app),ttl=20)
            else: return self.reply(404,dict(error='Not found'))
            self.reply(200,result)
        except ValueError as exc:
            self.reply(400,dict(error=str(exc)))
        except Exception:
            LOG.exception('analytics request failed')
            self.reply(503,dict(error='Nguồn dữ liệu đang chưa sẵn sàng. Vui lòng thử lại.'))

    def do_POST(self):
        if not self.authorized(admin=True): return
        path = urlsplit(self.path).path
        if path not in ('/api/simulation','/api/manual','/api/demo/sql','/api/demo/batch','/api/demo/flush'):
            return self.reply(404,dict(error='Not found'))
        try:
            size=int(self.headers.get('Content-Length','0'))
            if not 0<size<=(4096 if path=='/api/demo/sql' else 1024): raise ValueError('Yêu cầu không hợp lệ.')
            body=json.loads(self.rfile.read(size))
            if path == '/api/demo/sql':
                return self.reply(200,demo_api.run_sql(self.server.app, body))
            if path in ('/api/demo/batch','/api/demo/flush'):
                if body != {}: raise ValueError('Send an empty JSON object.')
                app=self.server.app
                return self.reply(200,demo_api.load_batch(app) if path=='/api/demo/batch' else demo_api.flush(app))
            if path == '/api/manual':
                return self.reply(200,manual_visits.submit(self.server.app.daily, body))
            if not isinstance(body,dict) or not body or not set(body)<={'enabled','speed'}:
                raise ValueError('Cần trường enabled hoặc speed.')
            daily=self.server.app.daily
            result=daily.set_speed(body['speed']) if 'speed' in body else None
            if 'enabled' in body: result=daily.set_enabled(body['enabled'])
            self.reply(200,result)
        except manual_visits.Conflict as exc:
            self.reply(409, dict(error=str(exc)))
        except (ValueError,TimeoutError) as exc:
            self.reply(400,dict(error=str(exc)))
        except Exception:
            LOG.exception('operator request failed')
            self.reply(503,dict(error='Máy chủ chưa xác nhận. Hãy thử lại cùng thao tác.'))


def main():
    logging.basicConfig(level=logging.INFO)
    app=Application()
    threading.Thread(target=app.warm,name='cache-warm',daemon=True).start()
    server=ThreadingHTTPServer(('0.0.0.0',8088),Handler)
    server.app=app
    try:
        server.serve_forever()
    finally:
        app.stop.set()
        app.thread.join(timeout=40)
        server.server_close()


if __name__=='__main__':
    main()
