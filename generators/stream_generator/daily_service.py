"""Persistent daily patient journeys; SQLite is a producer outbox, not analytics storage."""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import random
import sqlite3

from generators.hospital_model import Templates, day_plan
from generators.stream_generator.daily_schedule import build_schedule
from generators.stream_generator import provincial, manual_visits, handover

LOG = logging.getLogger(__name__)
LOCAL = timezone(timedelta(hours=7))
SLOTS = [{"start": "08:00", "end": "12:00", "weight": 3},
         {"start": "13:00", "end": "17:00", "weight": 2}]
DEPARTMENTS = ["ICU", "CARDIOLOGY", "INTERNAL_MEDICINE", "SURGERY", "EMERGENCY"]
# Share of new visits made by a patient handed over from the legacy system
# (a team assumption). Each handed-over patient comes back at most once.
RETURNING_SHARE = 0.2
# Demo speeds of the simulated hospital clock: arrivals come N times faster and
# every planned delay (wait, stay, lab turnaround) takes 1/N of the wall time.
SPEEDS = (1, 200, 500)
# Days after start_date that receive new arrivals (live profiles); at x200 a
# simulated day passes in about 7 minutes, at x500 in about 3.
ARRIVAL_DAYS = 366


def state_path(directory, profile):
    """SQLite file of a profile. The profile on real admissions starts a new one: the earlier live part stays as it was."""
    return Path(directory) / ('daily-sao-paulo.sqlite' if profile == provincial.SAO_PAULO else 'daily.sqlite')


def service_from_environment(directory=None):
    """The service configured by HOSPITAL_STATE_DIR and SIM_*, shared by the API and the handover."""
    profile = os.environ.get('SIM_PROFILE', provincial.PROFILE)
    templates = os.environ.get('SIM_TEMPLATES')
    return DailyService(state_path(directory or os.environ.get('HOSPITAL_STATE_DIR', '/state'), profile),
                        start_date=os.environ.get('SIM_START_DATE', '2026-11-21'),
                        visits=int(os.environ.get('SIM_DAILY_VISITS', '5315')), profile=profile,
                        templates=(lambda: Templates.load_uri(templates)) if templates else None)


def iso(value):
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def journey(visit, seed):
    visit_id = visit["visit_id"]
    rng = random.Random(hashlib.sha256(f"{seed}:{visit_id}".encode()).digest())
    arrival = datetime.fromisoformat(visit["arrival_time"].replace("Z", "+00:00"))
    department = rng.choices(DEPARTMENTS, weights=[1, 2, 3, 1, 3])[0]
    patient, encounter = "P-" + visit_id, "E-" + visit_id
    events = []

    def add(kind, at, **payload):
        events.append(dict(event_id=f"{visit_id}-{len(events)+1:02d}", event_type=kind,
                           event_time=iso(at), source="hospital-simulator", version=1,
                           payload=dict(patient_id=patient, encounter_id=encounter, **payload)))

    add("PATIENT_REGISTERED", arrival, registration_time=iso(arrival))
    add("ADMISSION", arrival, department=department,
        encounter_type="icu" if department == "ICU" else "inpatient")
    add("BED_ASSIGNED", arrival, department=department, bed_id=f"{department}-{visit_id}")
    add("LAB_RESULT", arrival+timedelta(minutes=rng.randint(10, 40)),
        test_code="GLU", test_name="Glucose", unit="mmol/L", result_value=8.5 if rng.random()<0.2 else 5.2,
        reference_low=3.9, reference_high=6.1)
    add("VITAL_MEASUREMENT", arrival+timedelta(minutes=45), heart_rate=rng.randint(65, 95),
        spo2=98, systolic_bp=120, diastolic_bp=80, temperature=36.8)
    if department == "ICU":
        add("TRANSFER", arrival+timedelta(hours=2), department="CARDIOLOGY",
            from_bed_id=f"ICU-{visit_id}", to_bed_id=f"CARDIOLOGY-{visit_id}")
        department = "CARDIOLOGY"
    duration = rng.randint(4, 8) + (24 if rng.random() < 0.2 else 0)
    discharge = arrival + timedelta(hours=duration)
    add("BED_RELEASED", discharge, department=department, bed_id=f"{department}-{visit_id}")
    add("DISCHARGE", discharge, department=department)
    return events


def _parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def wall_event(event, clock):
    """The event as sent: its virtual times moved to the wall clock (same shift for payload *_time fields).

    The payload also carries ``sim_time`` (the simulated time, so a stay can be measured whatever the
    speed or a pause) and ``sim_speed``.
    """
    event = dict(event, payload=dict(event.get('payload') or {}))
    simulated = dict(sim_time=event['event_time'], sim_speed=1 if clock is None else clock['speed'])
    planned = _parse(event['event_time']).timestamp()
    shift = DailyService._wall(clock, planned) - planned
    if not shift:
        event['payload'].update(simulated)
        return event
    moved = dict(event, event_time=iso(datetime.fromtimestamp(planned + shift, timezone.utc)))
    payload = dict(event.get('payload') or {})
    for key, value in payload.items():
        if key.endswith('_time') and isinstance(value, str):
            try:
                payload[key] = iso(datetime.fromtimestamp(_parse(value).timestamp() + shift, timezone.utc))
            except ValueError:
                pass
    moved['payload'] = {**payload, **simulated}
    return moved


class DailyService:
    def __init__(self, path, *, start_date="2026-11-21", visits=100, seed=42, profile="legacy", clock=None,
                 templates=None):
        """``templates``: real admissions for the sao-paulo profile, or a function that loads them."""
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        date.fromisoformat(start_date)
        versions = {provincial.LAI_CHAU: 2, provincial.DONG_ANH: 3, provincial.PROFILE: 5, provincial.SAO_PAULO: 1}
        max_visits = {provincial.DONG_ANH: 1000, provincial.PROFILE: 10000, provincial.SAO_PAULO: 10000}.get(profile, 500)
        if type(visits) is not int or not 1 <= visits <= max_visits:
            raise ValueError(f"daily visits must be 1..{max_visits}")
        if profile != 'legacy' and profile not in versions:
            raise ValueError('unknown simulator profile')
        if profile == provincial.SAO_PAULO and templates is None:
            raise ValueError('the sao-paulo profile needs its templates (SIM_TEMPLATES)')
        self.profile = profile
        self._templates = templates
        now = clock or datetime.now(timezone.utc)
        identity = dict(start_date=start_date, visits=visits, seed=seed, version=1)
        if profile != 'legacy':
            identity.update(version=versions[profile], profile=profile)
        self.config = identity
        with closing(self.connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS plans (day TEXT PRIMARY KEY, visits INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS arrivals (
                    visit_id TEXT PRIMARY KEY, due REAL NOT NULL, state TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS next_arrival ON arrivals(state, due);
                CREATE TABLE IF NOT EXISTS outbox (
                    event_id TEXT PRIMARY KEY, event_time TEXT NOT NULL, patient_id TEXT NOT NULL,
                    body TEXT NOT NULL, sent_at TEXT, kafka_partition INTEGER, kafka_offset INTEGER);
                CREATE INDEX IF NOT EXISTS pending ON outbox(sent_at, event_time);
                CREATE TABLE IF NOT EXISTS fast_periods (started REAL NOT NULL, ended REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS visit_facts (visit_id TEXT PRIMARY KEY, facts TEXT NOT NULL);
            """)
            db.executescript(manual_visits.SCHEMA)
            db.executescript(handover.SCHEMA)
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT value FROM settings WHERE key='identity'").fetchone()
            if old and json.loads(old[0]) != identity:
                previous = json.loads(old[0])
                from_legacy = previous.get('version') == 1 and profile != 'legacy'
                prior_version = versions.get(previous.get('profile'))
                upgrade = (prior_version is not None and previous.get('version') == prior_version
                           and prior_version < versions.get(profile, 0))
                upgrade |= previous.get('profile') == profile == provincial.PROFILE and previous.get('version') == 4
                if (not (from_legacy or upgrade) or
                    any(previous[k] != identity[k] for k in ('seed','start_date'))):
                    raise ValueError("simulation settings differ from persisted state")
                self._upgrade(db, now, from_legacy)
            db.execute("INSERT OR REPLACE INTO settings VALUES ('identity', ?)", (json.dumps(identity),))
            db.execute("INSERT OR IGNORE INTO settings VALUES ('enabled', 'false')")

    def _upgrade(self, db, now, from_legacy):
        # Replace visits with no broker acknowledgement. Already started journeys
        # keep all pending events. Replanning and the version change commit together.
        day = now.astimezone(LOCAL).date().isoformat()
        if from_legacy:
            db.execute("""DELETE FROM outbox WHERE patient_id IN (
                SELECT patient_id FROM outbox GROUP BY patient_id HAVING count(sent_at)=0)""")
        else:
            # Materialized visits may already have reached Kafka even when the
            # acknowledgement is pending. Keep their outbox and resource calendar.
            db.execute("DELETE FROM arrivals WHERE state='scheduled'")
        days = [r[0] for r in db.execute('SELECT day FROM plans WHERE day>=? ORDER BY day',(day,))]
        for planned in days:
            retained = db.execute("""SELECT count(*) FROM outbox WHERE event_id NOT GLOB 'MAN-*' AND json_extract(body,'$.event_type')='PATIENT_REGISTERED'
                AND date(event_time,'+7 hours')=?""",(planned,)).fetchone()[0]
            db.execute('DELETE FROM plans WHERE day=?',(planned,))
            self._plan(db,planned,since=now.timestamp(),retained=retained)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.execute("PRAGMA journal_mode=WAL")
        db.row_factory = sqlite3.Row
        return db

    # --- simulated hospital clock ------------------------------------------------
    # Journeys are planned on a simulated (virtual) clock. Without a 'clock'
    # setting the virtual time is the wall time, which is the behaviour before
    # speeds existed. Pausing freezes the virtual time; resuming continues from
    # it, and a speed change re-anchors it. Events still leave with wall-clock
    # event times: a virtual instant v is sent as wall(v), so the stream's
    # event-time rules (future events, watermark, 5-minute windows) are unchanged.

    @staticmethod
    def _clock(db):
        row = db.execute("SELECT value FROM settings WHERE key='clock'").fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def _enabled(db):
        return db.execute("SELECT value FROM settings WHERE key='enabled'").fetchone()[0] == "true"

    @classmethod
    def _virtual(cls, db, wall):
        clock, enabled = cls._clock(db), cls._enabled(db)
        if clock is None:
            return wall, 1
        if not enabled:
            return clock['virtual'], clock['speed']
        return clock['virtual'] + (wall - clock['wall']) * clock['speed'], clock['speed']

    @staticmethod
    def _wall(clock, virtual):
        return virtual if clock is None else clock['wall'] + (virtual - clock['virtual']) / clock['speed']

    def _anchor(self, db, wall, speed=None, enabled=None):
        virtual, current = self._virtual(db, wall)
        running = self._fast_since(db)
        if running is not None and wall > running:
            db.execute("INSERT INTO fast_periods VALUES (?, ?)", (running, wall))
        db.execute("INSERT OR REPLACE INTO settings VALUES ('clock', ?)",
                   (json.dumps(dict(virtual=virtual, wall=wall, speed=speed or current)),))
        if enabled is not None:
            db.execute("UPDATE settings SET value=? WHERE key='enabled'", (json.dumps(enabled),))

    @classmethod
    def _fast_since(cls, db):
        """Wall time since which the clock runs above real speed, or None."""
        clock = cls._clock(db)
        return clock['wall'] if clock and clock['speed'] > 1 and cls._enabled(db) else None

    def fast_periods(self, now=None):
        """Wall-clock periods above real speed, as (start, end); daily counts leave them out."""
        now = now or datetime.now(timezone.utc)
        with closing(self.connect()) as db:
            rows = [tuple(row) for row in db.execute("SELECT started, ended FROM fast_periods ORDER BY started")]
            running = self._fast_since(db)
        if running is not None:
            rows.append((running, now.timestamp()))
        return [tuple(datetime.fromtimestamp(value, timezone.utc) for value in row) for row in rows]

    def set_speed(self, speed, now=None):
        if type(speed) is not int or speed not in SPEEDS:
            raise ValueError("speed must be one of " + ", ".join(map(str, SPEEDS)))
        if self.profile == 'legacy' and speed != 1:
            raise ValueError("the legacy profile runs at real speed only")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._anchor(db, (now or datetime.now(timezone.utc)).timestamp(), speed=speed)
        return self.status()

    def status(self):
        with closing(self.connect()) as db:
            enabled = self._enabled(db)
            virtual, speed = self._virtual(db, datetime.now(timezone.utc).timestamp())
            clock = self._clock(db)
            counts = db.execute("SELECT count(*) AS planned_events, count(sent_at) AS sent_events, max(sent_at) AS last_sent_at FROM outbox").fetchone()
            missed = db.execute("SELECT count(*) FROM arrivals WHERE state='missed'").fetchone()[0]
            days = db.execute("SELECT day, visits FROM plans ORDER BY day DESC LIMIT 7").fetchall()
        paused_at = None if enabled or clock is None else iso(datetime.fromtimestamp(clock['wall'], timezone.utc))
        return dict(self.config, enabled=enabled, missed_visits=missed, **dict(counts), days=[dict(r) for r in days],
                    speed=speed, speeds=list(SPEEDS), paused_at=paused_at,
                    # None: never paused or sped up, the simulated time is the wall time.
                    simulated_time=None if clock is None else iso(datetime.fromtimestamp(virtual, timezone.utc)))

    def enabled(self):
        with closing(self.connect()) as db:
            return db.execute("SELECT value FROM settings WHERE key='enabled'").fetchone()[0]=='true'

    def set_enabled(self, enabled, now=None):
        if type(enabled) is not bool:
            raise ValueError("enabled must be boolean")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if enabled == self._enabled(db):
                pass
            elif self._clock(db) is None and enabled:
                db.execute("UPDATE settings SET value=? WHERE key='enabled'", (json.dumps(enabled),))
            else:  # pause freezes the simulated time, resume continues from it
                self._anchor(db, (now or datetime.now(timezone.utc)).timestamp(), enabled=enabled)
        return self.status()

    def plan_day(self, day):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            if not db.execute('SELECT 1 FROM plans WHERE day=?',(day,)).fetchone():
                self._plan(db,day)

    def _plan(self,db,day,since=0,retained=0):
        if self.profile == 'legacy':
            schedule = build_schedule(dict(date=day,timezone="Asia/Ho_Chi_Minh",seed=self.config['seed'],
                                           visits=self.config['visits'],slots=SLOTS))
            visits = (journey(visit,self.config['seed']) for visit in schedule)
        elif self.profile == provincial.SAO_PAULO:
            # The number of visits of a day is that of the real data; the 'visits' setting is not used.
            if callable(self._templates):
                self._templates = self._templates()
            visits = [visit for visit in day_plan(self._templates, date.fromisoformat(day), self.config['seed'])
                      if visit.arrival.timestamp() >= since]
            prefix = provincial.HOSPITALS[self.profile].prefix
            db.executemany("INSERT INTO visit_facts VALUES (?, ?)",
                           [(f"{prefix}-{v.key}", json.dumps(provincial.facts_of(v))) for v in visits])
            db.executemany("INSERT INTO arrivals VALUES (?, ?, 'scheduled')",
                           [(f"{prefix}-{v.key}", v.arrival.timestamp()) for v in visits])
            db.execute("INSERT INTO plans VALUES (?, ?)", (day, retained + len(visits)))
            return
        else:
            scheduled = list(provincial.schedule(day, self.config['visits'], self.config['seed'], since, self.profile))
            db.executemany("INSERT INTO arrivals VALUES (?, ?, 'scheduled')", scheduled)
            db.execute("INSERT INTO plans VALUES (?, ?)", (day, retained + len(scheduled)))
            return
        count = retained
        for events in visits:
            count += 1
            self._enqueue(db, events)
        db.execute('INSERT INTO plans VALUES (?,?)', (day, count))

    @staticmethod
    def _enqueue(db, events):
        db.executemany("INSERT INTO outbox(event_id,event_time,patient_id,body) VALUES (?,?,?,?)",
                       [(e['event_id'],e['event_time'],e['payload']['patient_id'],json.dumps(e)) for e in events])

    def _next_live_event(self, now, tolerance=3):
        """Next simulator event due at virtual time now (manual events are sent on the wall clock)."""
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE')
            # A 3 s delivery tolerance (in wall seconds) covers the 1 s scheduler
            # poll. Unstarted visits during downtime never enter Kafka or reserve a room/bed.
            db.execute("UPDATE arrivals SET state='missed' WHERE state='scheduled' AND due<?",
                       (now.timestamp()-tolerance,))
            pending = db.execute("""SELECT * FROM outbox WHERE sent_at IS NULL AND event_time<=?
                AND event_id NOT GLOB 'MAN-*' ORDER BY event_time,event_id LIMIT 1""", (iso(now),)).fetchone()
            if pending:
                return pending
            visit = db.execute("""SELECT visit_id,due FROM arrivals WHERE state='scheduled' AND due<=?
                ORDER BY due,visit_id LIMIT 1""", (now.timestamp(),)).fetchone()
            if not visit:
                return None
            row = db.execute("SELECT value FROM settings WHERE key='resource_calendar'").fetchone()
            free = json.loads(row[0]) if row else {}
            occupied = {r[0] for r in db.execute('SELECT bed_id FROM manual_visits WHERE bed_id IS NOT NULL')}
            facts = db.execute("SELECT facts FROM visit_facts WHERE visit_id=?", (visit[0],)).fetchone()
            events = provincial.journey(visit[0], visit[1], self.config['seed'], free, self.profile, blocked_beds=occupied,
                                        facts=json.loads(facts[0]) if facts else None)
            db.execute("DELETE FROM visit_facts WHERE visit_id=?", (visit[0],))
            events = self._returning(db, events, visit[0])
            self._enqueue(db, events)
            db.execute("INSERT OR REPLACE INTO settings VALUES ('resource_calendar',?)", (json.dumps(free),))
            db.execute("UPDATE arrivals SET state='started' WHERE visit_id=?", (visit[0],))
            return db.execute("SELECT * FROM outbox WHERE event_id=?", (events[0]['event_id'],)).fetchone()

    def _returning(self, db, events, visit_id):
        """Give a share of new visits to a handed-over legacy patient (same patient_id)."""
        if random.Random(f"{self.config['seed']}:{visit_id}:returning").random() >= RETURNING_SHARE:
            return events
        if self.profile == provincial.SAO_PAULO and any(e['event_type'] == 'ADMISSION' for e in events):
            return events  # an admission keeps the age and sex of the real one
        row = db.execute("SELECT patient_id FROM returning_patients WHERE visit_id IS NULL "
                         "ORDER BY patient_id LIMIT 1").fetchone()
        if row is None:
            return events
        db.execute("UPDATE returning_patients SET visit_id=? WHERE patient_id=?", (visit_id, row[0]))
        # The patient is already registered in the legacy system: no new registration.
        kept = [e for e in events if e['event_type'] != 'PATIENT_REGISTERED']
        for event in kept:
            event['payload']['patient_id'] = row[0]
        return kept

    def pending_manual(self, now=None, limit=200):
        with closing(self.connect()) as db:
            return db.execute("""SELECT * FROM outbox WHERE sent_at IS NULL AND event_id GLOB 'MAN-*'
                AND event_time<=? ORDER BY event_time,event_id LIMIT ?""",
                (iso(now or datetime.now(timezone.utc)), limit)).fetchall()

    def tick(self, send, now=None, limit=200):
        clock = (lambda: now) if now is not None else (lambda: datetime.now(timezone.utc))
        instant = clock()
        if instant.tzinfo is None:
            raise ValueError("clock must be timezone-aware")
        if not self.enabled():
            pending = self.pending_manual(instant, limit)
            for row in pending:
                self._publish(row, send, clock)
            return len(pending)
        today = instant.astimezone(LOCAL).date()
        first = date.fromisoformat(self.config['start_date'])
        last = min(today, first + timedelta(days=30))
        if self.profile != 'legacy':
            # Operator commands are wall-clock facts: send them whatever the simulated time.
            sent = 0
            for row in self.pending_manual(instant, limit):
                self._publish(row, send, clock)
                sent += 1
            with closing(self.connect()) as db:
                virtual, speed = self._virtual(db, instant.timestamp())
            day = datetime.fromtimestamp(virtual, LOCAL).date()
            if first <= day < first + timedelta(days=ARRIVAL_DAYS):
                self.plan_day(day.isoformat())
            while sent < limit and self.enabled():
                with closing(self.connect()) as db:
                    virtual, speed = self._virtual(db, clock().timestamp())
                row = self._next_live_event(datetime.fromtimestamp(virtual, timezone.utc), tolerance=3 * speed)
                if row is None:
                    break
                self._publish(row, send, clock, simulated=True)
                sent += 1
            return sent
        for offset in range((last-first).days+1):
            self.plan_day((first+timedelta(days=offset)).isoformat())
        with closing(self.connect()) as db:
            pending = db.execute("SELECT * FROM outbox WHERE sent_at IS NULL AND event_time<=? ORDER BY event_time,event_id LIMIT ?",
                                 (iso(instant), limit)).fetchall()
        sent = 0
        for row in pending:
            if not self.enabled():
                break
            self._publish(row, send, clock)
            sent += 1
        return sent

    def _publish(self, row, send, clock, simulated=False):
        # An ambiguous broker acknowledgement replays the same stable event ID.
        body = row['body']
        if simulated:
            with closing(self.connect()) as db:
                body = json.dumps(wall_event(json.loads(body), self._clock(db)))
        metadata = send(row['patient_id'], body.encode())
        with closing(self.connect()) as db, db:
            db.execute("UPDATE outbox SET sent_at=?, kafka_partition=?, kafka_offset=? WHERE event_id=?",
                       (iso(clock()), metadata.partition, metadata.offset, row['event_id']))
