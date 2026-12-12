"""Simulated hospital clock: x200 / x500 speeds, pause at the simulated time, wall-clock event times."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4
import json

import pytest

from generators.stream_generator import manual_visits as manual, provincial
from generators.stream_generator.daily_service import DailyService, iso, wall_event

T0 = datetime(2026, 11, 21, 3, tzinfo=timezone.utc)  # 10:00 in Hanoi, a busy hour


def service(tmp_path):
    return DailyService(tmp_path / 'daily.sqlite', start_date='2026-11-21', visits=5315, profile=provincial.PROFILE)


def run(svc, start, seconds, sent):
    """Tick once per wall second, like the API's producer loop."""
    def send(key, body):
        sent.append(json.loads(body))
        return SimpleNamespace(partition=0, offset=len(sent))
    for second in range(seconds + 1):
        svc.tick(send, start + timedelta(seconds=second), limit=5000)


def arrivals(svc, low, high):
    with svc.connect() as db:
        return db.execute("SELECT count(*) FROM arrivals WHERE due>? AND due<=?", (low, high)).fetchone()[0]


def test_x200_sends_200_simulated_minutes_per_wall_minute_at_wall_times(tmp_path):
    svc = service(tmp_path)
    svc.set_enabled(True, now=T0)
    svc.set_speed(200, now=T0)
    sent = []
    run(svc, T0, 60, sent)
    registered = [e for e in sent if e['event_type'] == 'PATIENT_REGISTERED']
    expected = arrivals(svc, T0.timestamp(), T0.timestamp() + 200 * 60)
    assert expected > 50 and len(registered) >= 0.95 * expected
    times = [datetime.fromisoformat(e['event_time'].replace('Z', '+00:00')) for e in sent]
    # Event times stay on the wall clock: the stream's future-event and watermark rules are unchanged.
    assert min(times) >= T0 - timedelta(seconds=3) and max(times) <= T0 + timedelta(seconds=61)
    status = svc.status()
    assert status['speed'] == 200 and status['speeds'] == [1, 200, 500]


def test_pause_freezes_the_simulated_time_and_resume_continues_from_it(tmp_path):
    svc = service(tmp_path)
    svc.set_enabled(True, now=T0)
    svc.set_speed(200, now=T0)
    sent = []
    run(svc, T0, 30, sent)
    paused = T0 + timedelta(seconds=30)
    svc.set_enabled(False, now=paused)
    count = len(sent)
    run(svc, T0 + timedelta(hours=1), 5, sent)
    assert len(sent) == count  # nothing new while paused
    status = svc.status()
    assert status['paused_at'] == iso(paused)
    assert status['simulated_time'] == iso(T0 + timedelta(minutes=100))  # 30 s at x200
    resumed = T0 + timedelta(hours=2)
    svc.set_enabled(True, now=resumed)
    run(svc, resumed, 10, sent)
    later = sent[count:]
    assert any(e['event_type'] == 'PATIENT_REGISTERED' for e in later)
    assert all(e['event_time'] >= iso(resumed - timedelta(seconds=3)) for e in later)
    with svc.connect() as db:  # visits of the pause were not dropped as missed
        missed = db.execute("SELECT count(*) FROM arrivals WHERE state='missed' AND due>?",
                            (T0.timestamp() + 6000,)).fetchone()[0]
    assert missed == 0


def test_manual_commands_leave_on_the_wall_clock_while_the_simulation_lags(tmp_path):
    svc = service(tmp_path)
    svc.set_enabled(True, now=T0)
    svc.set_enabled(False, now=T0 + timedelta(seconds=1))
    svc.set_enabled(True, now=T0 + timedelta(hours=3))  # simulated time is now 3 hours behind
    now = T0 + timedelta(hours=3, seconds=5)
    manual.submit(svc, dict(request_id=str(uuid4()), action='admit', code='DEMO-7', department='ICU'), now)
    sent = []
    run(svc, now, 1, sent)
    assert [e['event_type'] for e in sent if e['event_id'].startswith('MAN-')] == [
        'PATIENT_REGISTERED', 'ADMISSION', 'BED_ASSIGNED']


def test_wall_event_moves_the_event_and_payload_times_together():
    clock = dict(virtual=1000.0, wall=5000.0, speed=20)
    event = dict(event_id='X', event_time='1970-01-01T00:20:00.000Z',
                 payload=dict(registration_time='1970-01-01T00:20:00.000Z', bed_id='B1'))
    moved = wall_event(event, clock)
    # virtual 1200 s -> wall 5000 + (1200 - 1000) / 20 = 5010 s
    assert moved['event_time'] == '1970-01-01T01:23:30.000Z'
    assert moved['payload']['registration_time'] == moved['event_time']
    assert moved['payload']['bed_id'] == 'B1'
    assert moved['payload']['sim_time'] == '1970-01-01T00:20:00.000Z' and moved['payload']['sim_speed'] == 20
    # At real speed the event keeps its times; only the two simulation fields are added.
    same = wall_event(event, None)
    assert same['event_time'] == event['event_time']
    assert same['payload'] == {**event['payload'], 'sim_time': event['event_time'], 'sim_speed': 1}


def test_periods_above_real_speed_are_recorded(tmp_path):
    svc = service(tmp_path)
    svc.set_enabled(True, now=T0)
    assert svc.fast_periods(now=T0 + timedelta(hours=1)) == []
    minute = timedelta(minutes=1)
    svc.set_speed(200, now=T0 + minute)
    assert svc.fast_periods(now=T0 + 3 * minute) == [(T0 + minute, T0 + 3 * minute)]    # still running
    svc.set_enabled(False, now=T0 + 4 * minute)                                          # paused: nothing is sent
    svc.set_enabled(True, now=T0 + 10 * minute)
    svc.set_speed(1, now=T0 + 12 * minute)
    expected = [(T0 + minute, T0 + 4 * minute), (T0 + 10 * minute, T0 + 12 * minute)]
    assert svc.fast_periods(now=T0 + timedelta(hours=5)) == expected


def test_speed_is_validated(tmp_path):
    svc = service(tmp_path)
    for bad in (0, 2, 20, 200.0, '200', True):  # x20 is no longer offered
        with pytest.raises(ValueError):
            svc.set_speed(bad)
    assert svc.set_speed(500)['speed'] == 500
    legacy = DailyService(tmp_path / 'legacy.sqlite', start_date='2026-11-21', visits=2)
    with pytest.raises(ValueError):
        legacy.set_speed(200)
    assert legacy.set_speed(1)['speed'] == 1
