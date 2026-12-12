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
