"""API of the stay dashboard: fault comparison, people in hospital, request checks."""
import datetime as dt

import pytest

from dashboard.claims import views


def fault(number, kind="MISSING_DIAGNOSIS", expected="MISSING_DIAGNOSIS", sent_at=1000.0):
    return dict(number=number, kind=kind, expected=expected, stay_id=f"s{number}", partition=0, offset=number,
                manual=0, sent_at=sent_at)


def seen(offset, outcome, *reasons):
    return dict(kafka_partition=0, kafka_offset=offset, outcome=outcome, reasons=list(reasons))


def test_a_fault_is_caught_only_with_the_right_answer():
    faults = [fault(1), fault(2), fault(3, "DUPLICATE", "DUPLICATE"), fault(4, "LATE", "LATE"), fault(5)]
    stream = [seen(1, "REJECTED", "MISSING_DIAGNOSIS"), seen(2, "ACCEPTED"), seen(3, "DUPLICATE"), seen(4, "LATE"),
              seen(5, "REJECTED", "INVALID_AGE")]
    result = views.compare_faults(faults, stream, now=1300.0)
    assert [f["result"] for f in result["faults"]] == ["CAUGHT", "MISSED", "CAUGHT", "CAUGHT", "MISSED"]
    kinds = {k["kind"]: k for k in result["kinds"]}
    assert (kinds["MISSING_DIAGNOSIS"]["sent"], kinds["MISSING_DIAGNOSIS"]["caught"], kinds["MISSING_DIAGNOSIS"]["missed"]) == (3, 1, 2)
    assert (result["sent"], result["caught"], result["waiting"], result["missed"]) == (5, 3, 0, 2)


def test_a_fault_the_stream_has_not_read_yet_is_waiting_then_missed():
    assert views.compare_faults([fault(1)], [], now=1030.0)["faults"][0]["result"] == "WAITING"
    assert views.compare_faults([fault(1)], [], now=1000.0 + views.PATIENCE + 1)["faults"][0]["result"] == "MISSED"


def test_people_in_hospital_is_history_plus_stream():
    baseline = [dict(specialty="CLINICAL", in_hospital=100), dict(specialty="SURGICAL", in_hospital=50)]
    moves = [dict(specialty="CLINICAL", event_type="ADMISSION", events=10), dict(specialty="CLINICAL", event_type="DISCHARGE", events=4),
             dict(specialty="PEDIATRIC", event_type="ADMISSION", events=2)]
    assert views.in_hospital(baseline, moves) == {"CLINICAL": 106, "SURGICAL": 50, "PEDIATRIC": 2}


def day(number, admissions, discharges, in_hospital=None):
    row = dict(day=f"2026-04-{number:02d}", admissions=admissions, discharges=discharges, deaths=0)
    return row if in_hospital is None else dict(row, in_hospital=in_hospital)


def test_days_of_batch_and_stream_make_one_line():
    history = [day(6, 10, 8, 100), day(7, 12, 10, 102)]
    result = views.joined_days(history, [day(8, 5, 1), day(9, 2, 3)])
    assert [(r["day"][-2:], r["in_hospital"], r["live"]) for r in result] == [("06", 100, False), ("07", 102, False), ("08", 106, True), ("09", 105, True)]


def test_a_late_event_is_added_to_its_day_also_when_batch_has_that_day():
    result = views.joined_days([day(6, 10, 8, 100), day(7, 12, 10, 102)], [day(6, 1, 0), day(8, 5, 1)])
    assert [(r["admissions"], r["in_hospital"]) for r in result] == [(11, 101), (12, 103), (5, 107)]
    assert views.joined_days([day(7, 12, 10, 102)], [day(1, 0, 2)])[0]["in_hospital"] == 100     # before the shown days


def test_the_stream_counts_only_what_batch_has_not_read():
    assert views.not_folded("2026-03-31", None) == "1"
    assert views.not_folded("2026-04-07", {"0": 500, "1": 480}) == (
        "(event_day > '2026-04-07' OR NOT ((kafka_partition = 0 AND kafka_offset <= 500) OR (kafka_partition = 1 AND kafka_offset <= 480)))")


def test_every_minute_is_shown_also_an_empty_one():
    now = dt.datetime(2026, 12, 14, 0, 10, 30)
    rows = [dict(minute="2026-12-14 00:09:00", events=8, faults=1), dict(minute="2026-12-14 00:07:00", events=9, faults=0)]
    result = views.per_minute(rows, now, minutes=4)
    assert [(r["minute"][11:16], r["events"]) for r in result] == [("00:06", 0), ("00:07", 9), ("00:08", 0), ("00:09", 8)]


@pytest.mark.parametrize("value", ["", "x", "RDSP2604-1'; DROP TABLE", "RDSP2604-", "a" * 80])
def test_a_bad_stay_id_is_refused(value):
    with pytest.raises(ValueError):
        views.stay_id(value)


def test_stay_ids_of_real_and_broken_stays_are_accepted():
    assert views.stay_id(" RDSP2604-123456 ") == "RDSP2604-123456"
    assert views.stay_id("RDSP2604-12-fault3") == "RDSP2604-12-fault3"


def test_a_stay_of_the_batch_leads_back_to_its_published_row():
    assert views.source_row("RDSP2603-100267") == ("RDSP2603.dbc", 100267)
    with pytest.raises(ValueError):
        views.source_row("RDSP2603-1' OR '1'='1")


def test_the_gateway_lets_exactly_the_api_paths_through():
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    server = (root / "dashboard/claims/server.py").read_text(encoding="utf-8")
    nginx = (root / "infra/deploy/nginx/hospital.conf.template").read_text(encoding="utf-8")
    served = set(re.findall(r'"/api/([a-z]+)": ', server))
    assert served == set(re.search(r"\^/api/\(([a-z|]+)\)\$", nginx)[1].split("|"))
    assert "location ~ ^/api/(faults|sql)$" in nginx


def test_the_site_uses_only_paths_that_exist():
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parents[2] / "dashboard/claims"
    used = {path for file in (root / "static").glob("*.js") for path in re.findall(r"/api/([a-z]+)", file.read_text(encoding="utf-8"))}
    server = (root / "server.py").read_text(encoding="utf-8")
    assert used and all(f'"/api/{path}"' in server for path in used)


def test_what_batch_counted_comes_from_one_version_of_the_table():
    def row(day, specialty, in_hospital, offsets=None):
        return dict(day=day, specialty=specialty, admissions=3, discharges=1, deaths=0, in_hospital=in_hospital, offsets=offsets)
    state = views.batch_state([row("2026-04-07", "CLINICAL", 12, '{"0":5}'), row("2026-04-06", "CLINICAL", 10, '{"0":5}'),
                               row("2026-04-07", "SURGICAL", 8, '{"0":5}')])
    assert (state["day"], state["offsets"]) == ("2026-04-07", {"0": 5})
    assert state["in_hospital"] == [dict(specialty="CLINICAL", in_hospital=12), dict(specialty="SURGICAL", in_hospital=8)]
    assert [(d["day"], d["admissions"], d["in_hospital"]) for d in state["days"]] == [("2026-04-06", 3, 10), ("2026-04-07", 6, 20)]
    assert views.batch_state([row("2026-03-31", "CLINICAL", 1)])["offsets"] is None


def test_the_page_of_tables_knows_every_table_the_jobs_write():
    from spark.claims import batch, stream
    written = {*batch.TABLES.values(), stream.BRONZE, stream.SILVER, stream.QUARANTINE}
    assert {f"iceberg.{name}" for name in views.TABLES} == written


def test_the_replay_source_is_ready_only_after_spark_commits_it(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyarrow import fs

    import generators.hospital_model as model
    from dashboard.claims import server as claims_server
    from generators.stay_replay.sender import ReplayNotReady

    monkeypatch.setattr(model, "object_store", lambda: fs.LocalFileSystem())
    load = claims_server.replay_days(f"file://{tmp_path}/events")
    (tmp_path / "events" / "_temporary").mkdir(parents=True)          # batch job running: no day committed yet
    with pytest.raises(ReplayNotReady):
        load(dt.date(2026, 4, 1))
    day = tmp_path / "events" / "day=2026-04-01"
    day.mkdir()
    pq.write_table(pa.table({"event_type": ["ADMISSION"], "stay_id": ["S1"], "payload": ["{}"]}), day / "part.parquet")
    with pytest.raises(ReplayNotReady):                                # still no commit marker
        load(dt.date(2026, 4, 1))
    (tmp_path / "events" / "_SUCCESS").write_text("")
    assert load(dt.date(2026, 4, 1)) == [("ADMISSION", "S1", "{}")]
    assert load(dt.date(2026, 4, 2)) == []                             # a committed source without that day
