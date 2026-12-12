"""History of the simulated hospital, generated per range of days from the shared model."""
from collections import Counter
import datetime as dt

import pyarrow.parquet as pq
import pytest

from generators.batch_generator import history
from generators.batch_generator.schemas import ENTITY_SCHEMAS
from generators.hospital_model import LOCAL, day_plan
from spark.batch.generate_distributed import day_shards
from tests.unit.test_hospital_model import made_up

FIRST, LAST = dt.date(2025, 3, 3), dt.date(2025, 3, 9)


@pytest.fixture(scope="module")
def templates():
    return made_up()


@pytest.fixture(scope="module")
def data(templates):
    return history.generate_days(templates, FIRST, LAST, history_end=LAST, seed=7, shard=0)


def column(data, entity, name):
    return data[entity][name]


def test_every_planned_visit_becomes_one_encounter_with_its_diagnosis(templates, data):
    plan = [v for n in range(7) for v in day_plan(templates, FIRST + dt.timedelta(days=n), seed=7)]
    enc = data["encounters"]
    assert Counter(zip(enc["admission_time"], enc["department"], enc["urgent"])) \
        == Counter((v.arrival, v.department, v.urgent) for v in plan)
    real = Counter((v.arrival, v.diagnosis_code) for v in plan if v.real)
    assert not real - Counter(zip(enc["admission_time"], enc["diagnosis_code"]))


def test_age_and_sex_of_an_admitted_patient_are_those_of_the_real_admission(templates, data):
    people = {p: (g, y) for p, g, y in zip(*(data["patients"][n] for n in ("patient_id", "gender", "birth_year")))}
    plan = [v for n in range(7) for v in day_plan(templates, FIRST + dt.timedelta(days=n), seed=7)]
    for visit, patient in zip(plan, data["encounters"]["patient_id"], strict=True):      # same order as the plan
        assert people[patient][0] == visit.gender
        if visit.real:
            assert people[patient][1] == visit.arrival.year - visit.age


def test_a_returning_patient_comes_back_for_the_same_diagnosis(data):
    diagnoses = {}
    for patient, code in zip(data["encounters"]["patient_id"], data["encounters"]["diagnosis_code"]):
        diagnoses.setdefault(patient, set()).add(code)
    assert all(len(codes) == 1 for codes in diagnoses.values())


def test_some_patients_come_back_and_never_overlap(data):
    enc = data["encounters"]
    visits = {}
    for patient, start, end in zip(enc["patient_id"], enc["admission_time"], enc["discharge_time"]):
        visits.setdefault(patient, []).append((start, end))
    again = [sorted(v, key=lambda x: x[0]) for v in visits.values() if len(v) > 1]
    assert again
    for rows in again:
        assert all(a[1] is not None and a[1] <= b[0] for a, b in zip(rows, rows[1:]))


def test_visits_still_open_at_the_end_have_no_discharge(data):
    end = dt.datetime.combine(LAST + dt.timedelta(days=1), dt.time(), LOCAL)
    enc = data["encounters"]
    open_visits = [i for i, value in enumerate(enc["discharge_time"]) if value is None]
    assert open_visits and all(enc["status"][i] == "admitted" for i in open_visits)
    assert all(value <= end for value in enc["discharge_time"] if value is not None)
    for entity, name in (("lab_results", "measured_at"), ("vitals", "measured_at"), ("bed_events", "event_time")):
        assert max(data[entity][name]) <= end


def test_foreign_keys_and_unique_ids(data):
    for entity, key in (("patients", "patient_id"), ("encounters", "encounter_id"), ("lab_results", "lab_result_id"),
                        ("medications", "medication_id"), ("vitals", "measurement_id"), ("bed_events", "event_id")):
        assert len(set(data[entity][key])) == len(data[entity][key]) > 0
    known = set(data["encounters"]["encounter_id"])
    assert all(set(data[e]["encounter_id"]) <= known for e in ("lab_results", "medications", "vitals", "bed_events"))
    assert set(data["encounters"]["patient_id"]) == set(data["patients"]["patient_id"])


def test_shards_do_not_collide_and_are_repeatable(templates, data):
    other = history.generate_days(templates, FIRST + dt.timedelta(days=7), LAST + dt.timedelta(days=7),
                                  history_end=LAST + dt.timedelta(days=7), seed=7, shard=1)
    for entity, key in (("patients", "patient_id"), ("encounters", "encounter_id"), ("lab_results", "lab_result_id")):
        assert not set(data[entity][key]) & set(other[entity][key])
    assert history.generate_days(templates, FIRST, LAST, history_end=LAST, seed=7, shard=0) == data


def test_written_files_follow_the_source_contract_and_carry_defects(tmp_path, templates):
    rows = history.write_days(templates, FIRST, LAST, history_end=LAST, seed=7, shard=0, output_dir=tmp_path)
    for name, schema in ENTITY_SCHEMAS.items():
        table = pq.read_table(tmp_path / f"{name}.parquet")
        assert table.schema.names == schema.names and table.num_rows == rows[name]
    departments = set(pq.read_table(tmp_path / "encounters.parquet")["department"].to_pylist())
    assert departments - {"EMERGENCY", "ICU", "CARDIOLOGY", "INTERNAL_MEDICINE", "SURGERY"}


def test_day_shards_cover_the_range_once():
    shards = day_shards(dt.date(2025, 1, 1), dt.date(2025, 1, 31), 14)
    assert [(s["first"], s["last"], s["shard"]) for s in shards] == [
        ("2025-01-01", "2025-01-14", 0), ("2025-01-15", "2025-01-28", 1), ("2025-01-29", "2025-01-31", 2)]
    with pytest.raises(ValueError):
        day_shards(dt.date(2025, 2, 1), dt.date(2025, 1, 1), 14)


def test_open_visits_are_written_with_their_real_end_for_the_handover(tmp_path):
    templates = made_up()
    day = templates.first_day + dt.timedelta(days=100)
    data = history.generate_days(templates, day, day, history_end=day, seed=5, shard=2)
    history.write_days(templates, day, day, history_end=day, seed=5, shard=2, output_dir=tmp_path)
    open_rows = {row["encounter_id"]: row for row in pq.read_table(tmp_path / "open_visits.parquet").to_pylist()}
    columns = data["encounters"]
    expected = {e: (p, w, a) for e, p, w, a, left in zip(*(columns[n] for n in (
        "encounter_id", "patient_id", "department", "admission_time", "discharge_time"))) if left is None}
    assert expected and {e: (r["patient_id"], r["department"], r["admission_time"]) for e, r in open_rows.items()} == expected
    end = dt.datetime.combine(day + dt.timedelta(days=1), dt.time(), LOCAL)
    assert all(row["discharge_time"] > end for row in open_rows.values())
