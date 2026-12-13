"""Every Kafka record of the stay stream gets exactly one outcome."""
import datetime as dt
import json

import pytest

from spark.claims import rules, stream
from tests.unit.claims_session import spark  # noqa: F401  (fixture)
from tests.unit.test_claims_rules import STAY

NOW = dt.datetime(2026, 12, 13, 8, 0)


def event(kind="ADMISSION", day="2026-04-10", event_id="e1", version=1, **change):
    columns = rules.AT_ADMISSION if kind == "ADMISSION" else rules.SOURCE
    values = {name: STAY.get(name, "") for name in columns} | dict(DT_INTER="20260410")
    if kind == "DISCHARGE":
        values["DT_SAIDA"] = day.replace("-", "")
    payload = {"stay_id": "RDSP2604-1"} | values | change
    return json.dumps(dict(event_id=event_id, event_type=kind, event_time=day + "T00:00:00Z", source="sih-replay",
                           version=version, payload=payload))


def outcomes(spark, values, seen=(), newest=None):
    frame = spark.createDataFrame([("hospital.stays", 0, i, NOW, bytearray(v.encode())) for i, v in enumerate(values)],
                                  "topic string, partition int, offset bigint, timestamp timestamp, value binary")
    accepted = spark.createDataFrame([(e,) for e in seen], "event_id string")
    return [r.asDict() for r in stream.classify(frame, accepted, newest).orderBy("offset").collect()]


def test_a_good_admission_and_discharge_are_accepted(spark):
    first, second = outcomes(spark, [event(), event("DISCHARGE", "2026-04-12", "e2")])
    assert (first["outcome"], first["reasons"], first["event_day"]) == ("ACCEPTED", [], dt.date(2026, 4, 10))
    assert (first["stay_id"], first["specialty"], first["discharged_on"]) == ("RDSP2604-1", "CLINICAL", None)
    assert (second["outcome"], second["stay_days"], second["ending"]) == ("ACCEPTED", 2, "HOME")


def test_the_same_event_twice_counts_once(spark):
    assert [r["outcome"] for r in outcomes(spark, [event(), event()])] == ["ACCEPTED", "DUPLICATE"]
    assert outcomes(spark, [event()], seen=["e1"])[0]["outcome"] == "DUPLICATE"


def test_an_event_far_behind_the_newest_day_is_late_but_kept(spark):
    newest = dt.date(2026, 4, 13)
    assert outcomes(spark, [event(day="2026-04-10")], newest=newest)[0]["outcome"] == "LATE"
    assert outcomes(spark, [event(day="2026-04-12", DT_INTER="20260412")], newest=newest)[0]["outcome"] == "ACCEPTED"


@pytest.mark.parametrize("value, reasons", [
    ('{"event_id": "e1", "event_type": "ADM', ["INVALID_JSON"]),
    (event(version=99), ["UNSUPPORTED_VERSION"]),
    (event(DIAG_PRINC=""), ["MISSING_DIAGNOSIS"]),
    (event(CNES="", IDADE="200"), ["MISSING_HOSPITAL", "INVALID_AGE"]),
    (event("DISCHARGE", "2026-04-09"), ["DISCHARGE_BEFORE_ADMISSION"]),
    (event().replace("ADMISSION", "LAB_RESULT"), ["UNSUPPORTED_EVENT_TYPE"]),
    (event().replace('"stay_id": "RDSP2604-1"', '"stay_id": ""'), ["MISSING_STAY_ID"]),
    (event(day="not a day", DT_INTER="20260410"), ["INVALID_EVENT_TIME"]),
    (event(day="2026-04-11"), ["EVENT_DAY_MISMATCH"])])
def test_a_broken_event_is_rejected_with_its_reason(spark, value, reasons):
    row = outcomes(spark, [value])[0]
    assert (row["outcome"], row["reasons"]) == ("REJECTED", reasons)


def test_a_rejected_event_does_not_block_the_corrected_one(spark):
    assert [r["outcome"] for r in outcomes(spark, [event(DIAG_PRINC=""), event()])] == ["REJECTED", "ACCEPTED"]


def test_no_record_is_lost(spark):
    rows = outcomes(spark, [event(), event(), "x", event(event_id="e3", version=2), event(event_id="e4")])
    assert [r["outcome"] for r in rows] == ["ACCEPTED", "DUPLICATE", "REJECTED", "REJECTED", "ACCEPTED"]


def test_the_topic_of_the_stays_survives_the_loss_of_one_kafka_machine():
    import yaml
    from pathlib import Path

    topic = next(yaml.safe_load_all((Path(__file__).parents[2] / "infra/k8s/claims/stream.yaml").read_text(encoding="utf-8")))
    assert topic["kind"] == "KafkaTopic" and topic["spec"]["replicas"] == 3
