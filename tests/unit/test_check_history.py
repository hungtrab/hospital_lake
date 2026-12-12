"""Comparison of a generated history with the real admissions it copies."""
import datetime as dt

from spark.batch.check_history import compare, expected_admissions
from tests.unit.test_hospital_model import made_up


def test_the_expected_counts_are_those_of_the_source_days():
    templates = made_up()
    first = templates.first_day
    rows = expected_admissions(templates, first, first + dt.timedelta(days=1), settled_days=0)
    assert sum(rows["month_ward"].values()) == len(templates.of_day(first)) + len(templates.of_day(first + dt.timedelta(days=1)))
    assert sum(rows["weekday"].values()) == sum(rows["month_ward"].values())
    assert set(rows["stay_ward"]) == {person.department for person in templates.of_day(first)}
    assert expected_admissions(templates, first, first)["stay_ward"] == {}    # stays may still be open


def test_differences_above_the_limit_are_reported():
    expected = {"a": 1000, "b": 1000, "c": 4}
    assert compare("x", expected, {"a": 1040, "b": 1000, "c": 6}, limit=0.05) == []    # tiny groups: absolute slack
    problems = compare("x", expected, {"a": 1100, "c": 4}, limit=0.05)
    assert [p["key"] for p in problems] == ["a", "b"] and problems[0]["found"] == 1100


def test_an_unexpected_group_is_a_problem():
    assert compare("x", {"a": 100}, {"a": 100, "z": 50}, limit=0.05)[0]["key"] == "z"
