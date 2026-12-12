from datetime import datetime, timedelta, timezone
import io
import json
from types import SimpleNamespace

import pytest

from generators.stream_generator import daily_service, handover, provincial
from generators.stream_generator.daily_service import DailyService
from spark.streaming.realtime_aggregates import payload_values

T0 = datetime(2026, 11, 21, 3, tzinfo=timezone.utc)
LINES = [
    "V\tE0000000000007\tP00000007\ticu\tICU\t2026-08-30 10:00:00\n",
    "V\tE0000000001007\tP00000107\tinpatient\tCARDIOLOGY\t2026-08-31 09:00:00\n",
    "V\tE0000000002007\tP00000207\toutpatient\tCARDIOLOGY\t2026-08-31 11:00:00\n",
    "P\tP00000007\n", "P\tP00000307\n", "P\tP00000407\n",
]


def service(tmp_path):
    return DailyService(tmp_path / "daily.sqlite", profile=provincial.PROFILE)


def outbox(svc):
    with svc.connect() as db:
        return [json.loads(r[0]) for r in db.execute("SELECT body FROM outbox ORDER BY event_time, event_id")]


def test_open_visits_continue_with_their_ids_and_leave_once(tmp_path):
    svc = service(tmp_path)
    visits, patients = handover.parse(LINES)
    counts = handover.hand_over(svc, visits, patients, now=T0)
    assert counts == dict(visits=3, handed_over=2, already=0, no_bed=0, skipped_type=1, patients=2)
    events = outbox(svc)
    assert [e["event_type"] for e in events[:4]] == ["ADMISSION", "BED_ASSIGNED"] * 2
    for event in events:
        assert payload_values(json.dumps(event["payload"]), event["event_type"], 1)[-1] is None
    admissions = {e["payload"]["encounter_id"]: e for e in events if e["event_type"] == "ADMISSION"}
    assert set(admissions) == {"E0000000000007", "E0000000001007"}
    assert admissions["E0000000000007"]["payload"]["patient_id"] == "P00000007"
    assert all(e["event_time"] == "2026-11-21T03:00:00.000Z" for e in admissions.values())
    discharges = [e for e in events if e["event_type"] == "DISCHARGE"]
    assert len(discharges) == 2
    low, high = (provincial.HOSPITALS[provincial.PROFILE].stay_days[i] for i in (0, 1))
    for event in discharges:
        stay = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00")) - T0
        assert timedelta(days=low) <= stay <= timedelta(days=high)
    # Running the handover again adds nothing.
    again = handover.hand_over(svc, visits, patients, now=T0)
    assert again["handed_over"] == 0 and again["already"] == 2 and again["patients"] == 0
    assert len(outbox(svc)) == len(events)


def test_handover_takes_only_free_beds(tmp_path):
    svc = service(tmp_path)
    beds = provincial.HOSPITALS[provincial.PROFILE].beds["ICU"]
    busy = {f"ICU-B{i:03}": T0.timestamp() + 3600 for i in range(1, beds + 1)}
    with svc.connect() as db:
        db.execute("INSERT OR REPLACE INTO settings VALUES ('resource_calendar', ?)", (json.dumps(busy),))
    visits, _ = handover.parse(LINES[:1])
    assert handover.hand_over(svc, visits, [], now=T0)["no_bed"] == 1
    assert outbox(svc) == []


def test_the_handed_over_bed_is_not_given_to_a_new_visit(tmp_path):
    svc = service(tmp_path)
    visits, _ = handover.parse(LINES[:1])
    handover.hand_over(svc, visits, [], now=T0)
    with svc.connect() as db:
        calendar = json.loads(db.execute("SELECT value FROM settings WHERE key='resource_calendar'").fetchone()[0])
    assert calendar["ICU-B001"] > T0.timestamp() + 86400


def test_returning_patient_reuses_the_legacy_id_once_without_registering(tmp_path, monkeypatch):
    svc = service(tmp_path)
    handover.hand_over(svc, [], ["P00000307"], now=T0)
    monkeypatch.setattr(daily_service, "RETURNING_SHARE", 1.0)
    svc.set_enabled(True)
    sent = []
    send = lambda key, body: sent.append((key, json.loads(body))) or SimpleNamespace(partition=0, offset=len(sent))
    svc.plan_day("2026-11-21")
    with svc.connect() as db:
        due = db.execute("SELECT min(due) FROM arrivals").fetchone()[0]
    svc.tick(send, now=datetime.fromtimestamp(due + 1, timezone.utc), limit=400)
    reused = [body for key, body in sent if body["payload"]["patient_id"] == "P00000307"]
    assert reused and all(key == "P00000307" for key, body in sent if body["payload"]["patient_id"] == "P00000307")
    assert "PATIENT_REGISTERED" not in {b["event_type"] for b in reused}
    assert len({b["payload"]["encounter_id"] for b in reused}) == 1
    with svc.connect() as db:
        assert db.execute("SELECT count(*) FROM returning_patients WHERE visit_id IS NOT NULL").fetchone()[0] == 1


def test_malformed_lines_fail_loudly():
    with pytest.raises(ValueError):
        handover.parse(["V\tE1\tP1\ticu\n"])
    with pytest.raises(ValueError):
        handover.parse(["X\tP1\n"])


def test_main_reads_stdin(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr("sys.stdin", io.StringIO("".join(LINES)))
    monkeypatch.setenv("SIM_PROFILE", provincial.PROFILE)
    caplog.set_level("INFO")
    assert handover.main(["--state", str(tmp_path / "daily.sqlite")]) == 0
    assert '"handed_over": 2' in caplog.text


def test_open_visits_and_patients_come_from_the_history_files(tmp_path, monkeypatch):
    import datetime as dt

    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyarrow import fs

    from generators import hospital_model
    from generators.batch_generator.history import OPEN_VISITS

    monkeypatch.setattr(hospital_model, 'object_store', lambda: fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem()))
    for name in ('open_visits', 'patients'):
        (tmp_path / 'w' / name).mkdir(parents=True)
    leave = dt.datetime(2026, 12, 20, 3, tzinfo=dt.timezone.utc)
    row = dict(encounter_id='E1', patient_id='P1', encounter_type='icu', department='ICU',
               admission_time=leave - dt.timedelta(days=9), discharge_time=leave)
    pq.write_table(pa.Table.from_pylist([row], schema=OPEN_VISITS), tmp_path / 'w' / 'open_visits' / 'part-0.parquet')
    for part in range(2):
        pq.write_table(pa.table({'patient_id': [f'P{part}{n}' for n in range(5)] + [None]}),
                       tmp_path / 'w' / 'patients' / f'part-{part}.parquet')
    visits, patients = handover.from_history('s3a://w', 3)
    assert visits == [dict(row, admission_time=row['admission_time'].isoformat(), discharge_time=leave.isoformat())]
    assert len(set(patients)) == 3 and all(p.startswith('P1') for p in patients)   # the most recent patients
