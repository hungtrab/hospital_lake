"""Finished days of the stream become part of the batch result."""
import datetime as dt

import pytest

from spark.claims import batch, fold
from tests.unit.claims_session import spark  # noqa: F401  (fixture)
from tests.unit.test_claims_batch import raw  # noqa: F401  (fixture)
from tests.unit.test_claims_stream import NOW, event

SPLIT = dt.date(2026, 4, 12)


def record(partition, offset, value):
    return bytearray(value.encode()), partition, offset, NOW


def stay(kind, day, stay_id, *, admitted="20260410", **change):
    return event(kind, day, f"{stay_id}-{kind}", DT_INTER=admitted, stay_id=stay_id, **change)


@pytest.fixture(scope="module")
def bronze(spark):  # noqa: F811
    return spark.createDataFrame([
        record(0, 1, stay("ADMISSION", "2026-04-10", "RDSP2604-1")),
        record(0, 2, stay("ADMISSION", "2026-04-10", "RDSP2604-1")),                      # the same event again
        record(0, 3, stay("ADMISSION", "2026-04-10", "RDSP2604-2", DIAG_PRINC="")),       # broken
        record(1, 7, stay("DISCHARGE", "2026-04-11", "RDSP2604-1")),
        record(1, 8, stay("ADMISSION", "2026-04-11", "RDSP2604-3", admitted="20260411")),
        record(1, 9, stay("DISCHARGE", "2026-04-13", "RDSP2604-3", admitted="20260411")),  # after the split
        record(1, 10, stay("ADMISSION", "2026-04-13", "RDSP2604-4", admitted="20260413")),
        record(0, 4, stay("DISCHARGE", "2026-04-11", "RDSP2603-2", admitted="20260330")),  # open since the history
        record(0, 5, stay("DISCHARGE", "2026-04-11", "RDSP2604-9", admitted="20260409")),  # its admission never came
    ], "raw_payload binary, _kafka_partition int, _kafka_offset bigint, _kafka_timestamp timestamp").cache()


@pytest.fixture(scope="module")
def stays(raw, bronze):  # noqa: F811
    base, _ = batch.silver(raw, batch.SPLIT)
    return fold.merge(base, fold.accepted(bronze), SPLIT).cache()


def test_finished_days_of_the_stream_join_the_history(stays):
    rows = {r["stay_id"]: r for r in stays.collect()}
    assert set(rows) == {"RDSP2603-1", "RDSP2603-2", "RDSP2603-9", "RDSP2604-1", "RDSP2604-3", "RDSP2604-9"}
    assert stays.count() == 6 and stays.columns == list(batch.STAY_COLUMNS)
    assert (rows["RDSP2604-1"]["discharged_on"], rows["RDSP2604-1"]["stay_days"]) == (dt.date(2026, 4, 11), 1)
    assert rows["RDSP2603-2"]["discharged_on"] == dt.date(2026, 4, 11)          # closed by the stream
    assert rows["RDSP2604-3"]["discharged_on"] is None                          # left after the split
    assert rows["RDSP2603-1"]["stay_days"] == 7                                 # the history did not change
    assert rows["RDSP2604-9"]["admitted_on"] == dt.date(2026, 4, 9)


def test_daily_figures_count_the_folded_days(stays):
    rows = {(r["day"], r["specialty"]): r for r in batch.daily(stays, dt.date(2026, 3, 9), SPLIT).collect()}
    last = rows[dt.date(2026, 4, 11), "CLINICAL"]
    assert (last["admissions"], last["discharges"], last["in_hospital"]) == (1, 3, 1)
    assert rows[dt.date(2026, 4, 10), "CLINICAL"]["admissions"] == 1
    assert max(day for day, _ in rows) == dt.date(2026, 4, 11)


def test_the_result_knows_how_far_it_read_the_stream(bronze):
    assert fold.offsets(bronze) == {0: 5, 1: 10}


def test_the_stream_keeps_its_newest_days():
    assert fold.split_day(dt.date(2026, 4, 15), keep=7) == dt.date(2026, 4, 8)
    assert fold.split_day(dt.date(2026, 4, 5), keep=7) == batch.SPLIT           # never before the published history
    assert fold.split_day(None, keep=7) == batch.SPLIT
