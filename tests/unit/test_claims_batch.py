"""Silver, Gold and the replay source made from the published stays."""
import datetime as dt
import json

import pytest

from spark.claims import batch, rules
from tests.unit.claims_session import spark  # noqa: F401  (fixture)
from tests.unit.test_claims_rules import STAY

SPLIT = dt.date(2026, 4, 1)
ROWS = [
    dict(),                                                          # 1: closed, 7 days
    dict(DT_INTER="20260330", DT_SAIDA="20260405", MORTE="1", COBRANCA="41"),   # 2: open on the split day
    dict(DT_INTER="20260402", DT_SAIDA="20260404"),                  # 3: belongs to the stream
    dict(DT_INTER="20260312", DT_SAIDA="20260301"),                  # 4: rejected
    dict(IDENT="5"),                                                 # 5: set aside
    dict(DT_INTER="20260701", DT_SAIDA="20260702"),                  # 6: after the last complete month
    dict(DT_INTER="20260629", DT_SAIDA="20260705"),                  # 7: only its admission is replayed
    dict(CNES="", DT_INTER="20260403", DT_SAIDA="20260404"),         # 8: a source error the stream must catch
    dict(DT_INTER="20260312", DT_SAIDA="20260313", ESPEC="01", MORTE="1", COBRANCA="41", VAL_TOT="100.00"),  # 9
]


@pytest.fixture(scope="module")
def raw(spark):  # noqa: F811
    rows = [{name: "" for name in rules.SOURCE} | STAY | change for change in ROWS]
    schema = ", ".join(f"{name} string" for name in rules.SOURCE) + ", _source_file string, _source_row bigint"
    return spark.createDataFrame([(*(row[n] for n in rules.SOURCE), "RDSP2603.dbc", i + 1)
                                  for i, row in enumerate(rows)], schema).cache()


@pytest.fixture(scope="module")
def silver(raw):
    stays, rejected = batch.silver(raw, SPLIT)
    return stays.cache(), rejected.cache()


def test_history_holds_admissions_before_the_split(silver):
    rows = {r["stay_id"]: r for r in silver[0].collect()}
    assert set(rows) == {"RDSP2603-1", "RDSP2603-2", "RDSP2603-9"}
    assert rows["RDSP2603-1"]["stay_days"] == 7


def test_what_happens_after_the_split_is_not_known_to_history(silver):
    row = silver[0].where("stay_id = 'RDSP2603-2'").first()
    assert [row[n] for n in ("discharged_on", "stay_days", "died", "cost", "ending", "icu_days", "procedure_code")] == [None] * 7


def test_rejected_rows_keep_their_reasons_and_raw_text(silver):
    rows = {r["stay_id"]: r for r in silver[1].collect()}
    assert rows["RDSP2603-4"]["reasons"] == ["DISCHARGE_BEFORE_ADMISSION"]
    assert json.loads(rows["RDSP2603-4"]["raw"])["DT_SAIDA"] == "20260301"
    assert rows["RDSP2603-5"]["reasons"] == ["LONG_STAY_CONTINUATION"]
    assert "RDSP2603-8" in rows


def test_daily_counts_and_people_in_hospital(silver):
    rows = {(r["day"], r["specialty"]): r for r in batch.daily(silver[0], dt.date(2026, 3, 9), SPLIT).collect()}
    clinical = lambda d: rows[dt.date(2026, 3, d), "CLINICAL"]
    assert [clinical(d)["in_hospital"] for d in (9, 10, 16, 17, 30, 31)] == [0, 1, 1, 0, 1, 1]
    assert clinical(10)["admissions"] == 1 and clinical(17)["discharges"] == 1
    surgical = rows[dt.date(2026, 3, 13), "SURGICAL"]
    assert (surgical["discharges"], surgical["deaths"], surgical["in_hospital"]) == (1, 1, 0)
    assert len(rows) == 23 * 2                          # every day has a row for every specialty


def test_statistics_cover_the_stays_that_ended_in_the_period(silver):
    rows = batch.by_group(silver[0], ["specialty"], dt.date(2026, 3, 1), SPLIT).collect()
    found = {r["specialty"]: r.asDict() for r in rows}
    assert found["CLINICAL"] == dict(specialty="CLINICAL", stays=1, stay_days=7, long_stays=1, deaths=0, urgent=1,
                                     icu_stays=1, icu_days=2, cost=1234.5)
    assert found["SURGICAL"]["deaths"] == 1 and found["SURGICAL"]["long_stays"] == 0


def test_replay_holds_real_events_in_date_order(raw):
    events = [(str(r["day"]), r["event_type"], r["stay_id"]) for r in
              batch.replay(raw, SPLIT, dt.date(2026, 6, 30)).orderBy("day", "event_type", "stay_id").collect()]
    assert events == [("2026-04-02", "ADMISSION", "RDSP2603-3"), ("2026-04-03", "ADMISSION", "RDSP2603-8"),
                      ("2026-04-04", "DISCHARGE", "RDSP2603-3"), ("2026-04-04", "DISCHARGE", "RDSP2603-8"),
                      ("2026-04-05", "DISCHARGE", "RDSP2603-2"), ("2026-06-29", "ADMISSION", "RDSP2603-7")]


def test_an_admission_event_tells_nothing_of_the_discharge(raw):
    rows = {r["event_type"]: json.loads(r["payload"]) for r in
            batch.replay(raw, SPLIT, dt.date(2026, 6, 30)).where("stay_id = 'RDSP2603-3'").collect()}
    assert set(rows["ADMISSION"]) == {"stay_id", *rules.AT_ADMISSION}
    assert set(rows["DISCHARGE"]) == {"stay_id", *rules.SOURCE}


def test_source_quality_counts_every_reason_and_every_row(raw):
    rows = {r["reason"]: r["rows"] for r in batch.source_quality(raw).collect()}
    assert rows == {"ALL": 9, "DISCHARGE_BEFORE_ADMISSION": 1, "LONG_STAY_CONTINUATION": 1, "MISSING_HOSPITAL": 1}


def test_valid_and_rejected_stays_share_one_check_of_the_rows(raw):
    """Both Silver outputs read the checked rows from the cache, so Spark reads and checks Bronze only once."""
    fresh = raw.sparkSession.createDataFrame(raw.rdd, raw.schema)       # not cached itself
    stays, rejected = batch.silver(fresh, SPLIT)
    for frame in (stays, rejected):
        assert "InMemoryRelation" in frame._jdf.queryExecution().withCachedData().toString()
    assert {r.stay_id for r in rejected.collect()} == {r.stay_id for r in batch.silver(raw, SPLIT)[1].collect()}
    fresh.sparkSession.catalog.clearCache()
