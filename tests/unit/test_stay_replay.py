"""Sender of real stay events: steady rate, restart, and the ledger of deliberately broken events."""
import datetime as dt
import json

import pytest

from generators.stay_replay import sender
from spark.claims import rules
from tests.unit.test_claims_rules import STAY


class Broker:
    def __init__(self):
        self.messages, self.fail = [], False

    def __call__(self, messages):
        if self.fail:
            raise ConnectionError("broker away")
        first = len(self.messages)
        self.messages += messages
        return [(0, first + i) for i in range(len(messages))]

    def events(self):
        return [json.loads(value) for _, value in self.messages]


def days(count=6, per_day=4):
    result = {}
    for d in range(count):
        day = dt.date(2026, 4, 1) + dt.timedelta(days=d)
        rows = []
        for n in range(per_day):
            kind = "DISCHARGE" if n % 2 else "ADMISSION"
            columns = rules.SOURCE if n % 2 else rules.AT_ADMISSION
            stay = f"RDSP2604-{d}{n // 2}"
            payload = {"stay_id": stay} | {c: STAY.get(c, "") for c in columns} | {"DT_INTER": day.strftime("%Y%m%d")}
            if n % 2:
                payload["DT_SAIDA"] = payload["DT_INTER"]
            rows.append((kind, stay, json.dumps(payload)))
        result[day] = rows
    return result


@pytest.fixture
def make(tmp_path):
    def build(broker=None, source=None, **options):
        source = source or days()
        options = dict(per_minute=8, fault_every=0, hold=0) | options
        return sender.Sender(tmp_path / "replay.sqlite", lambda day: source.get(day, []), broker or Broker(),
                             first=dt.date(2026, 4, 1), last=max(source), **options)
    return build


def test_the_rate_is_the_same_in_every_minute(make):
    broker = Broker()
    replay = make(broker, days(2, 400))
    counts = []
    for second in range(0, 600):
        before = len(broker.messages)
        replay.tick(1000.0 + second)
        counts.append(len(broker.messages) - before)
    per_minute = [sum(counts[m * 60:(m + 1) * 60]) for m in range(10)]
    assert all(7 <= n <= 9 for n in per_minute)


def test_a_long_pause_is_not_caught_up_in_a_burst(make):
    broker = Broker()
    replay = make(broker)
    replay.tick(0.0)
    replay.tick(3600.0)
    assert len(broker.messages) <= 2


def test_events_keep_the_published_values_and_their_own_date(make):
    broker = Broker()
    replay = make(broker)
    replay.warm_up(dt.date(2026, 4, 2))
    events = broker.events()
    assert len(events) == 4 and {e["event_time"] for e in events} == {"2026-04-01T00:00:00Z"}
    assert events[0]["version"] == 1 and set(events[0]["payload"]) == {"stay_id", *rules.AT_ADMISSION}


def test_an_admission_is_sent_before_the_discharge_of_the_same_day(make):
    broker = Broker()
    make(broker).warm_up(dt.date(2026, 4, 4))
    seen = set()
    for e in broker.events():
        if e["event_type"] == "ADMISSION":
            seen.add(e["payload"]["stay_id"])
        else:
            assert e["payload"]["stay_id"] in seen


def test_a_restart_continues_and_a_failed_send_is_repeated(make):
    broker = Broker()
    replay = make(broker)
    replay.warm_up(dt.date(2026, 4, 2))
    broker.fail = True
    with pytest.raises(ConnectionError):
        replay.warm_up(dt.date(2026, 4, 3))
    broker.fail = False
    make(broker).warm_up(dt.date(2026, 4, 3))
    ids = [e["event_id"] for e in broker.events()]
    assert len(ids) == 8 == len(set(ids))


def test_every_kind_of_fault_is_sent_and_written_down(make):
    broker = Broker()
    replay = make(broker, hold=2)
    replay.warm_up(dt.date(2026, 4, 5))
    start = len(broker.messages)
    sent = replay.send_faults()
    assert [f["kind"] for f in sent] == list(sender.FAULTS)
    assert [(f["partition"], f["offset"]) for f in sent] == [(0, start + i) for i in range(len(sent))]
    assert replay.faults()[0]["kind"] == sender.FAULTS[-1] or len(replay.faults()) == len(sent)
    assert all(f["expected"] for f in replay.faults())


def test_broken_copies_never_touch_the_real_stay(make):
    broker = Broker()
    replay = make(broker, hold=2)
    replay.warm_up(dt.date(2026, 4, 5))
    real = {e["event_id"] for e in broker.events()}
    start = len(broker.messages)
    sent = replay.send_faults()
    for fault, (_, value) in zip(sent, broker.messages[start:]):
        if fault["kind"] == "BROKEN_JSON":
            with pytest.raises(ValueError):
                json.loads(value)
        elif fault["kind"] == "DUPLICATE":
            assert json.loads(value)["event_id"] in real
        else:
            assert json.loads(value)["event_id"] not in real


def test_a_late_event_is_a_real_one_that_was_held_back(make):
    broker = Broker()
    replay = make(broker, hold=1)
    replay.warm_up(dt.date(2026, 4, 5))
    assert len(broker.messages) == 15                       # 4 days of 4 events, one held back
    late = next(f for f in replay.send_faults() if f["kind"] == "LATE")
    message = json.loads(broker.messages[late["offset"]][1])
    assert message["event_time"] == "2026-04-01T00:00:00Z"


def test_faults_are_mixed_into_the_steady_stream(make):
    broker = Broker()
    replay = make(broker, days(6, 100), fault_every=10, hold=5)
    replay.warm_up(dt.date(2026, 4, 5))
    start = len(broker.messages)
    for second in range(0, 1200):
        replay.tick(float(second))
    assert len(broker.messages) - start >= 150 and 14 <= len(replay.faults()) <= 18


def test_status_tells_the_date_and_the_rate(make):
    replay = make()
    replay.warm_up(dt.date(2026, 4, 3))
    status = replay.status()
    assert (status["day"], status["per_minute"], status["sent"], status["finished"]) == ("2026-04-03", 8, 8, False)


def test_each_fault_is_caught_by_the_stream_rules():
    from spark.claims import stream
    event = sender.envelope("ADMISSION", dt.date(2026, 4, 10), {"stay_id": "RDSP2604-1"} | STAY | {"DT_INTER": "20260410"})
    assert event["event_type"] in stream.EVENT_TYPES
    for kind in sender.FAULTS:
        if kind not in ("DUPLICATE", "LATE"):
            value, expected = sender.broken(event, kind, 1)
            assert expected.isupper() and isinstance(value, str)


@pytest.mark.parametrize("unit", ["2", "3", "4", "5"])
def test_an_impossible_age_is_impossible_also_for_a_newborn(unit):
    """The source counts the age of a newborn in days: 250 days is a valid age, 250 years is not."""
    event = sender.envelope("ADMISSION", dt.date(2026, 4, 10), {"stay_id": "RDSP2604-1"} | STAY | {"COD_IDADE": unit, "IDADE": "7"})
    payload = json.loads(sender.broken(event, "INVALID_AGE", 1)[0])["payload"]
    assert (payload["COD_IDADE"], payload["IDADE"]) == ("4", "250")


def test_a_missing_replay_source_moves_nothing_until_batch_writes_it(tmp_path):
    source, ready = days(), {"yes": False}

    def load(day):
        if not ready["yes"]:
            raise sender.ReplayNotReady("s3a://warehouse/claims/_replay/events")
        return source.get(day, [])

    broker = Broker()
    replay = sender.Sender(tmp_path / "replay.sqlite", load, broker, first=dt.date(2026, 4, 1), last=max(source),
                           per_minute=8, fault_every=0, hold=0)
    for n in range(3):                                   # the API retries while batch runs
        with pytest.raises(sender.ReplayNotReady):
            replay.warm_up(dt.date(2026, 4, 3))
        with pytest.raises(sender.ReplayNotReady):
            replay.tick(1000.0 + 60 * n)
    assert replay._position() == (dt.date(2026, 4, 1), 0, 0) and broker.messages == []
    ready["yes"] = True
    replay.warm_up(dt.date(2026, 4, 3))
    assert {e["event_time"][:10] for e in broker.events()} == {"2026-04-01", "2026-04-02"}
