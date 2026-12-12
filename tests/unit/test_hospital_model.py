"""The hospital model shared by history, live stream and load tests. All rows here are made up."""
from collections import Counter
import datetime as dt

import pytest

from generators.hospital_model import ADMISSION_SHARE, LOCAL, Template, Templates, day_plan, diagnosis_group

FIRST = dt.date(2025, 1, 6)                                                   # a Monday


def made_up(days=371):
    rows = []
    for n in range(days):
        day = FIRST + dt.timedelta(days=n)
        for i in range(60 if day.weekday() < 5 else 30):
            urgent = i % 3 != 0 if day.weekday() < 5 else i % 10 != 0
            ward = ("SURGERY", "INTERNAL_MEDICINE", "CARDIOLOGY", "ICU")[i % 4]
            rows.append(Template(day, i % 12, 20 + i, "F" if i % 2 else "M", "I21" if ward == "CARDIOLOGY" else "K35",
                                 ward, urgent))
    return Templates(rows)


@pytest.fixture(scope="module")
def templates():
    return made_up()


def test_every_real_admission_of_the_day_appears_with_its_facts(templates):
    day = dt.date(2025, 3, 11)
    admitted = [v for v in day_plan(templates, day, seed=1) if v.real]
    facts = Counter((v.stay_days, v.age, v.gender, v.diagnosis_code, v.department, v.urgent) for v in admitted)
    assert facts == Counter((t.stay_days, t.age, t.gender, t.diagnosis_code, t.department, t.urgent)
                            for t in templates.of_day(day))
    assert {v.encounter_type for v in admitted if v.department == "ICU"} == {"icu"}


def test_the_simulated_stay_crosses_72_hours_exactly_when_the_real_one_lasted_over_3_days(templates):
    for n in range(14):
        for visit in day_plan(templates, dt.date(2025, 3, 10) + dt.timedelta(days=n), seed=1):
            if visit.real:
                hours = (visit.end - visit.arrival).total_seconds() / 3600
                assert hours > 0 and (hours > 72) == (visit.stay_days > 3)
                assert (visit.end.astimezone(LOCAL).date() - visit.arrival.astimezone(LOCAL).date()).days \
                    == visit.stay_days


def test_visits_arrive_on_their_local_day_in_order(templates):
    day = dt.date(2025, 3, 11)
    plan = day_plan(templates, day, seed=1)
    assert {v.arrival.astimezone(LOCAL).date() for v in plan} == {day}
    assert plan == sorted(plan, key=lambda v: v.arrival)
    assert len({v.key for v in plan}) == len(plan)


def test_admissions_are_the_published_share_of_all_visits(templates):
    plan = [v for n in range(28) for v in day_plan(templates, dt.date(2025, 3, 3) + dt.timedelta(days=n), seed=1)]
    assert sum(v.real for v in plan) / len(plan) == pytest.approx(ADMISSION_SHARE, rel=0.03)


def test_simulated_visits_follow_the_real_weekday_curve(templates):
    tuesday, sunday = (Counter(v.encounter_type for v in day_plan(templates, day, seed=1) if not v.real)
                       for day in (dt.date(2025, 3, 11), dt.date(2025, 3, 16)))
    assert sunday["outpatient"] / tuesday["outpatient"] == pytest.approx(3 / 20, abs=0.02)     # planned admissions
    assert sunday["emergency"] / tuesday["emergency"] == pytest.approx(27 / 40, abs=0.02)      # urgent admissions


def test_days_outside_the_data_replay_the_same_weekday_52_weeks_away(templates):
    after = templates.last_day + dt.timedelta(days=1)
    assert templates.source_day(after) == after - dt.timedelta(days=364)
    assert templates.source_day(dt.date(2028, 2, 29)).weekday() == dt.date(2028, 2, 29).weekday()
    assert templates.first_day <= templates.source_day(dt.date(2023, 5, 1)) <= templates.last_day
    assert day_plan(templates, dt.date(2028, 2, 29), seed=1)


def test_a_day_missing_inside_the_data_is_not_empty():
    rows = [t for t in made_up(400).rows() if t.admitted_on != dt.date(2026, 1, 20)]
    templates = Templates(rows)
    assert templates.source_day(dt.date(2026, 1, 20)) == dt.date(2025, 1, 21)


def test_templates_need_a_full_year():
    with pytest.raises(ValueError, match="364 days"):
        made_up(300)


def test_same_arguments_give_the_same_plan(templates):
    day = dt.date(2025, 3, 11)
    assert day_plan(templates, day, seed=1) == day_plan(templates, day, seed=1)
    assert day_plan(templates, day, seed=1) != day_plan(templates, day, seed=2)


def test_scale_multiplies_the_day_and_keeps_the_first_copy(templates):
    day = dt.date(2025, 3, 11)
    one, five = day_plan(templates, day, seed=1), day_plan(templates, day, seed=1, scale=5)
    assert len(five) == 5 * len(one)
    assert set(one) <= set(five) and len({v.key for v in five}) == len(five)
    with pytest.raises(ValueError, match="scale"):
        day_plan(templates, day, seed=1, scale=0)


@pytest.mark.parametrize("code,group", [
    ("I21", "circulatory"), ("J18", "respiratory"), ("K35", "digestive"), ("D25", "neoplasms"), ("D64", "blood"),
    ("H25", "eye_ear"), ("S72", "injury"), ("T81", "injury"), ("U07", "infectious"), ("Z03", "other"),
    (None, "unknown"), ("", "unknown"), ("??", "unknown"),
])
def test_diagnosis_group_is_the_icd10_chapter(code, group):
    assert diagnosis_group(code) == group


def test_parquet_round_trip(tmp_path, templates):
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = templates.rows()
    pq.write_table(pa.table({name: [getattr(t, name) for t in rows] for name in Template._fields}
                            | {"hospital": ["x"] * len(rows)}), tmp_path / "part-0.parquet")
    again = Templates.load(tmp_path)
    day = dt.date(2025, 7, 1)
    assert Counter(again.of_day(day)) == Counter(templates.of_day(day))
    assert (again.first_day, again.last_day) == (templates.first_day, templates.last_day)
