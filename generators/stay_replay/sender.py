"""Send real hospital stays to Kafka at a steady rate, with deliberately broken events in between.

The events come from the published records (spark/claims/batch.py, `replay`). The source has dates but no
hours, so the rate is fixed in events per minute and the date of the data moves on when a day is sent.

Faults: copies of real events with one thing broken, an exact repeat, or a real event that was held back.
Each is written to a ledger with its Kafka position, so the website can compare what was sent broken with
what the stream caught.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path

FAULTS = ("DUPLICATE", "LATE", "DISCHARGE_BEFORE_ADMISSION", "MISSING_DIAGNOSIS", "INVALID_DIAGNOSIS",
          "MISSING_HOSPITAL", "INVALID_AGE", "BROKEN_JSON", "UNSUPPORTED_VERSION")
LATE_AFTER = 3                                # days; the stream calls an event late from two days on
BATCH = 500
Message = tuple[str, str]                     # key, value


def envelope(kind: str, day: dt.date, payload: dict) -> dict:
    return dict(event_id=f"{payload['stay_id']}-{kind.lower()}", event_type=kind, event_time=f"{day}T00:00:00Z",
                source="sih-replay", version=1, payload=payload)


def broken(event: dict, kind: str, number: int) -> tuple[str, str]:
    """A copy of a real event with one thing broken, and the reason the stream must give."""
    stay = f"{event['payload']['stay_id']}-fault{number}"
    copy = event | dict(event_id=f"{stay}-{event['event_type'].lower()}", payload=event["payload"] | {"stay_id": stay})
    payload = copy["payload"]
    if kind == "BROKEN_JSON":
        text = json.dumps(copy, ensure_ascii=False)
        return text[:len(text) // 2], "INVALID_JSON"
    if kind == "UNSUPPORTED_VERSION":
        return json.dumps(copy | {"version": 99}), kind
    if kind == "DISCHARGE_BEFORE_ADMISSION":
        day = dt.date.fromisoformat(copy["event_time"][:10])
        payload["DT_INTER"] = (day + dt.timedelta(days=5)).strftime("%Y%m%d")
        return json.dumps(copy), kind
    payload.update({"MISSING_DIAGNOSIS": {"DIAG_PRINC": ""}, "INVALID_DIAGNOSIS": {"DIAG_PRINC": "?99"},
                    "MISSING_HOSPITAL": {"CNES": ""},
                    "INVALID_AGE": {"COD_IDADE": "4", "IDADE": "250"}}[kind])     # unit 4 = years; a newborn has days
    return json.dumps(copy), kind


class ReplayNotReady(RuntimeError):
    """The replay source does not exist yet (claims batch has not run); nothing may move the position."""


class Sender:
    def __init__(self, path: str | Path, load: Callable[[dt.date], Sequence[tuple[str, str, str]]],
                 send: Callable[[list[Message]], list[tuple[int, int]]], *, first: dt.date, last: dt.date,
                 per_minute: float = 8, fault_every: int = 20, hold: int = 60):
        self.load, self.send, self.first, self.last = load, send, first, last
        self.per_minute, self.fault_every, self.hold = per_minute, fault_every, hold
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS position (id INTEGER PRIMARY KEY CHECK (id = 1), day TEXT, done INTEGER,
                                                 sent INTEGER, last_sent_at REAL);
            CREATE TABLE IF NOT EXISTS held (day TEXT, value TEXT);
            CREATE TABLE IF NOT EXISTS faults (number INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, expected TEXT,
                stay_id TEXT, kafka_partition INTEGER, kafka_offset INTEGER, manual INTEGER, sent_at REAL);
            CREATE UNIQUE INDEX IF NOT EXISTS held_once ON held (value);
        """)
        self.db.execute("INSERT OR IGNORE INTO position VALUES (1, ?, 0, 0, NULL)", (str(first),))
        self._day: tuple[dt.date, list[dict]] | None = None
        self._last_tick: float | None = None
        self._owed = 0.0
        self._recent: dict[str, dict] = {}                 # last real event of each type, the model for faults

    # position -----------------------------------------------------------------------------------------

    def _position(self) -> tuple[dt.date, int, int]:
        day, done, sent = self.db.execute("SELECT day, done, sent FROM position").fetchone()
        return dt.date.fromisoformat(day), done, sent

    def _events(self, day: dt.date) -> list[dict]:
        if self._day is None or self._day[0] != day:
            # A fixed mixed order; an admission stays before the discharge of the same stay.
            rows = sorted(self.load(day), key=lambda r: (hashlib.sha1(r[1].encode()).digest(), r[0]))
            self._day = day, [envelope(kind, day, json.loads(payload)) for kind, _, payload in rows]
        return self._day[1]

    def _send_next(self, limit: int, stop: dt.date | None = None) -> int:
        """Send up to `limit` events of the current day; returns how many places the position moved."""
        day, done, sent = self._position()
        if day > self.last or (stop and day >= stop):
            return 0
        events = self._events(day)
        part = events[done:done + limit]
        if not part:
            self.db.execute("UPDATE position SET day = ?, done = 0", (str(day + dt.timedelta(days=1)),))
            return self._send_next(limit, stop)
        held = []
        free = self.hold - self.db.execute("SELECT count(*) FROM held").fetchone()[0]
        if free > 0 and done == 0:
            held, part = part[:1], part[1:]                # one per day until the store is full
        if part:
            self.send([(e["payload"]["stay_id"], json.dumps(e, ensure_ascii=False)) for e in part])
            self._recent.update({e["event_type"]: e for e in part})
        with self.lock:
            self.db.executemany("INSERT OR IGNORE INTO held VALUES (?, ?)",
                                [(str(day), json.dumps(e, ensure_ascii=False)) for e in held])
            self.db.execute("UPDATE position SET done = ?, sent = ?, last_sent_at = ?",
                            (done + len(part) + len(held), sent + len(part), time.time()))
        return len(part) + len(held)

    # sending ------------------------------------------------------------------------------------------

    def warm_up(self, until: dt.date, pace: Callable[[], None] = lambda: None) -> int:
        """Send every day before `until` as fast as the broker takes it."""
        total = 0
        while moved := self._send_next(BATCH, until):
            total += moved
            pace()
        day, _, _ = self._position()
        if day < until <= self.last:                       # the day before `until` was the last with events
            self.db.execute("UPDATE position SET day = ?, done = 0", (str(until),))
        return total

    def tick(self, now: float) -> int:
        """Send what the steady rate allows since the last call."""
        elapsed = 60.0 / self.per_minute if self._last_tick is None else max(0.0, now - self._last_tick)
        self._last_tick = now
        self._owed = min(1.0, self._owed) + elapsed * self.per_minute / 60.0
        if self._owed < 1.0:
            return 0
        self._owed = min(self._owed, 2.0) - 1.0            # a pause is not made up for with a burst
        moved = self._send_next(1)
        sent = self._position()[2]
        if moved and self.fault_every and sent % self.fault_every == 0:
            self.send_faults([FAULTS[sent // self.fault_every % len(FAULTS)]], manual=False)
        return moved

    def send_faults(self, kinds: Sequence[str] = FAULTS, *, manual: bool = True) -> list[dict]:
        """Send one event of each kind and write it to the ledger. A kind without material is left out."""
        result = []
        with self.lock:
            for kind in kinds:
                number = self.db.execute("SELECT coalesce(max(number), 0) + 1 FROM faults").fetchone()[0]
                made = self._fault(kind, number)
                if made is None:
                    continue
                stay, value, expected, held = made
                partition, offset = self.send([(stay, value)])[0]
                self.db.execute("INSERT INTO faults (kind, expected, stay_id, kafka_partition, kafka_offset, manual, "
                                "sent_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                                (kind, expected, stay, partition, offset, int(manual), time.time()))
                if held:
                    self.db.execute("DELETE FROM held WHERE value = ?", (value,))
                result.append(dict(kind=kind, expected=expected, stay_id=stay, partition=partition, offset=offset))
        return result

    def _fault(self, kind: str, number: int) -> tuple[str, str, str, bool] | None:
        if kind == "LATE":
            limit = str(self._position()[0] - dt.timedelta(days=LATE_AFTER))
            row = self.db.execute("SELECT value FROM held WHERE day <= ? ORDER BY day LIMIT 1", (limit,)).fetchone()
            return row and (json.loads(row[0])["payload"]["stay_id"], row[0], "LATE", True)
        event = self._model("DISCHARGE" if kind == "DISCHARGE_BEFORE_ADMISSION" else "ADMISSION")
        if event is None:
            return None
        if kind == "DUPLICATE":
            return event["payload"]["stay_id"], json.dumps(event, ensure_ascii=False), "DUPLICATE", False
        value, expected = broken(event, kind, number)
        return f"{event['payload']['stay_id']}-fault{number}", value, expected, False

    def _model(self, kind: str) -> dict | None:
        """The last real event of this type that was sent, also after a restart."""
        if kind not in self._recent:
            day, done, _ = self._position()
            # the first event of a day may have been held back and not sent
            sent = [e for e in self._events(day)[1:done] if e["event_type"] == kind]
            if not sent and day > self.first:
                sent = [envelope(k, day - dt.timedelta(days=1), json.loads(p))
                        for k, _, p in self.load(day - dt.timedelta(days=1)) if k == kind]
                held = {json.loads(v)["event_id"] for v, in self.db.execute("SELECT value FROM held")}
                sent = [e for e in sent if e["event_id"] not in held]
            if not sent:
                return None
            self._recent[kind] = sent[-1]
        return self._recent[kind]

    # reading ------------------------------------------------------------------------------------------

    def faults(self, limit: int = 100_000) -> list[dict]:
        rows = self.db.execute("SELECT number, kind, expected, stay_id, kafka_partition, kafka_offset, manual, sent_at "
                               "FROM faults ORDER BY number DESC LIMIT ?", (limit,)).fetchall()
        names = ("number", "kind", "expected", "stay_id", "partition", "offset", "manual", "sent_at")
        return [dict(zip(names, row)) for row in rows]

    def status(self) -> dict:
        day, done, sent = self._position()
        last = self.db.execute("SELECT last_sent_at FROM position").fetchone()[0]
        return dict(day=str(min(day, self.last)), done_today=done, sent=sent, per_minute=self.per_minute,
                    last_sent_at=last, finished=day > self.last)
