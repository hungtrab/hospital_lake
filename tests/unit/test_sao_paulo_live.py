"""Live simulator on real admissions (profile sao-paulo-v1): facts, stays and the speed buttons."""
from collections import defaultdict
import datetime as dt
import json
from types import SimpleNamespace

import pytest

from generators.hospital_model import LOCAL, Template, Templates, day_plan
from generators.stream_generator import handover, provincial
from generators.stream_generator.daily_service import DailyService, SPEEDS

START = dt.date(2026, 1, 5)                                             # a Monday


def templates():
    """Made-up admissions: 12 a day with stays of 0 to 6 days."""
    rows = []
    for n in range(364):
        day = START + dt.timedelta(days=n)
        for k in range(12):
            rows.append(Template(day, k % 7, 30 + k, "MF"[k % 2], ("I21", "K35", "J18")[k % 3],
                                 ("CARDIOLOGY", "SURGERY", "ICU", "INTERNAL_MEDICINE")[k % 4], k % 3 > 0))
    return Templates(rows)


@pytest.fixture(scope="module")
def real():
    return templates()


def service(tmp_path, real, name="daily.sqlite"):
    return DailyService(tmp_path / name, start_date=START.isoformat(), visits=100, seed=7,
                        profile=provincial.SAO_PAULO, templates=real)


def drive(svc, begin, seconds, sent, step=1):
    def send(key, body):
        sent.append(json.loads(body))
        return SimpleNamespace(partition=0, offset=len(sent))
    for second in range(0, seconds + 1, step):
        svc.tick(send, begin + dt.timedelta(seconds=second), limit=100_000)


def midnight(day=START):
    return dt.datetime.combine(day, dt.time(), LOCAL).astimezone(dt.timezone.utc)


def visits_of(events):
    visits = defaultdict(dict)
    for event in events:
        visits[event["payload"]["encounter_id"]][event["event_type"]] = event
    return visits


def at(text):
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00"))


def simulated_stays(events):
    return {key: at(visit["DISCHARGE"]["payload"]["sim_time"]) - at(visit["ADMISSION"]["payload"]["sim_time"])
            for key, visit in visits_of(events).items() if {"ADMISSION", "DISCHARGE"} <= visit.keys()}


def test_every_planned_visit_becomes_one_journey_with_the_real_facts(real):
    planned = day_plan(real, START, 7)
    free, journeys = {}, []
    for visit in planned:
        journeys.append(provincial.journey("SP-" + visit.key, visit.arrival.timestamp(), 7, free,
                                           provincial.SAO_PAULO, facts=provincial.facts_of(visit)))
    for visit, events in zip(planned, journeys):
        kinds = {event["event_type"]: event for event in events}
        payload = events[0]["payload"]
        assert (payload["age_years"], payload["gender"], payload["diagnosis_code"], payload["urgent"]) == (
            visit.age, visit.gender, visit.diagnosis_code, visit.urgent)
        assert ("ADMISSION" in kinds) == visit.real
        if visit.real:
            stay = at(kinds["DISCHARGE"]["event_time"]) - at(kinds["ADMISSION"]["event_time"])
            assert abs(stay - (visit.end - visit.arrival)) < dt.timedelta(seconds=1)
            assert kinds["ADMISSION"]["payload"]["department"] == visit.department
            assert kinds["ADMISSION"]["payload"]["encounter_type"] == visit.encounter_type
        else:
            assert (payload["visit_type"], payload["care_department"]) == (visit.encounter_type, visit.department)
            assert "OUTPATIENT_COMPLETED" in kinds
    assert sum(visit.real for visit in planned) == 12


def test_the_day_plan_is_scheduled_once_and_survives_a_restart(tmp_path, real):
    svc = service(tmp_path, real)
    svc.plan_day(START.isoformat())
    service(tmp_path, real).plan_day(START.isoformat())
    with svc.connect() as db:
        rows = db.execute("SELECT visit_id, due FROM arrivals ORDER BY visit_id").fetchall()
    expected = sorted(("SP-" + visit.key, visit.arrival.timestamp()) for visit in day_plan(real, START, 7))
    assert [(row["visit_id"], row["due"]) for row in rows] == expected


def test_the_simulated_stay_is_the_same_at_every_speed_and_through_a_pause(tmp_path, real):
    begin = midnight()
    fast, changed = [], []
    svc = service(tmp_path, real, "fast.sqlite")
    svc.set_enabled(True, now=begin)
    svc.set_speed(500, now=begin)
    drive(svc, begin, 10 * 86400 // 500, fast)

    svc = service(tmp_path, real, "changed.sqlite")
    svc.set_enabled(True, now=begin)
    svc.set_speed(200, now=begin)
    drive(svc, begin, 600, changed)
    svc.set_enabled(False, now=begin + dt.timedelta(seconds=600))       # an hour's pause
    resumed = begin + dt.timedelta(seconds=4200)
    svc.set_enabled(True, now=resumed)
    drive(svc, resumed, 600, changed)
    svc.set_speed(500, now=resumed + dt.timedelta(seconds=600))
    drive(svc, resumed + dt.timedelta(seconds=601), 1200, changed)

    one, other = simulated_stays(fast), simulated_stays(changed)
    common = one.keys() & other.keys()
    assert len(common) > 40
    plan = {"E-SP-" + visit.key: visit.end - visit.arrival
            for offset in range(12) for visit in day_plan(real, START + dt.timedelta(days=offset), 7) if visit.real}
    second = dt.timedelta(seconds=1)
    assert all(abs(one[key] - plan[key]) < second and abs(other[key] - plan[key]) < second for key in common)
    assert {event["payload"]["sim_speed"] for event in fast} == {500}
    assert {200, 500} == {event["payload"]["sim_speed"] for event in changed}


def test_real_speed_marks_events_with_their_own_time(tmp_path, real):
    svc, sent, begin = service(tmp_path, real), [], midnight() + dt.timedelta(hours=8)
    svc.set_enabled(True, now=begin)
    drive(svc, begin, 1800, sent, step=2)
    assert sent and all(e["payload"]["sim_speed"] == 1 and e["payload"]["sim_time"] == e["event_time"] for e in sent)
    assert SPEEDS == (1, 200, 500)


def test_open_visits_of_the_history_leave_at_their_real_time(tmp_path, real):
    svc, now = service(tmp_path, real), midnight()
    leave = now + dt.timedelta(days=3, hours=5)
    visit = dict(encounter_id="E1", patient_id="P1", encounter_type="icu", department="ICU",
                 admission_time="2026-01-01T00:00:00+00:00", discharge_time=leave.isoformat())
    late = dict(visit, encounter_id="E2", discharge_time=(now - dt.timedelta(hours=1)).isoformat())
    counts = handover.hand_over(svc, [visit, late], ["P9"], now=now)
    assert counts["handed_over"] == 2
    with svc.connect() as db:
        body = {row["event_id"]: json.loads(row["body"]) for row in db.execute("SELECT event_id, body FROM outbox")}
    assert at(body["HO-E1-04"]["event_time"]) == leave
    assert at(body["HO-E2-04"]["event_time"]) >= now                     # due already: leaves at once
    assert body["HO-E1-01"]["payload"]["legacy_admission_time"] == visit["admission_time"]


def test_a_patient_of_the_history_comes_back_only_for_a_visit_without_admission(tmp_path, real, monkeypatch):
    from generators.stream_generator import daily_service
    monkeypatch.setattr(daily_service, "RETURNING_SHARE", 1.0)
    svc, sent, begin = service(tmp_path, real), [], midnight()
    handover.hand_over(svc, [], [f"P{n}" for n in range(5000)], now=begin)
    svc.set_enabled(True, now=begin)
    svc.set_speed(200, now=begin)
    drive(svc, begin, 432, sent)
    visits = visits_of(sent).values()
    back = [v for v in visits if any(not e["payload"]["patient_id"].startswith("P-") for e in v.values())]
    assert back and not any("ADMISSION" in v for v in back)


def test_the_profile_needs_its_templates(tmp_path):
    with pytest.raises(ValueError, match="templates"):
        DailyService(tmp_path / "x.sqlite", profile=provincial.SAO_PAULO)
