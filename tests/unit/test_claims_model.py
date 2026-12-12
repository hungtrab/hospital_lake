"""Long-stay model: labels, inputs known at admission, and the same answer outside Spark."""
import datetime as dt

import pytest

from spark.claims import model, predict, rules
from tests.unit.claims_session import spark  # noqa: F401  (fixture)

SPLIT = dt.date(2026, 4, 1)
STAY = "hospital string, specialty string, urgent boolean, sex string, age int, admitted_on date, diagnosis string, " \
       "diagnosis_group string, requested_procedure string, stay_days int"


def stays(spark, rows):
    return spark.createDataFrame(rows, STAY)


def row(admitted, days, diagnosis="J189", age=60, specialty="CLINICAL", procedure="P1", hospital="H1"):
    return (hospital, specialty, True, "F", age, admitted, diagnosis, "respiratory", procedure, days)


def test_an_open_stay_is_long_once_it_lasted_more_than_three_days(spark):
    rows = stays(spark, [row(dt.date(2026, 3, 1), None), row(dt.date(2026, 3, 30), None), row(dt.date(2026, 3, 1), 3),
                         row(dt.date(2026, 3, 1), 4)])
    assert [r["label"] for r in model.labelled(rows, SPLIT).orderBy("admitted_on", "stay_days").collect()] == [1, 0, 1]


def test_no_input_is_known_only_at_discharge():
    assert not {"icu_days", "cost", "ending", "died", "procedure_code", "discharged_on", "stay_days"} & set(predict.INPUTS)


def test_rates_are_pulled_to_the_average_when_rare(spark):
    rows = model.labelled(stays(spark, [row(dt.date(2025, 2, 1), 9)] * 200 + [row(dt.date(2025, 2, 1), 1, "A009")] * 199
                                + [row(dt.date(2025, 2, 1), 9, "B019")]), SPLIT)
    table = model.rates(rows)
    assert table["diagnosis"]["J18"] > 0.85 and table["diagnosis"]["A00"] < 0.15
    assert 0.45 < table["diagnosis"]["B01"] < 0.6
    assert table["specialty"]["CLINICAL"] == pytest.approx(table["overall"], abs=0.01)


def test_the_network_learns_and_python_gives_the_answer_of_spark(spark):
    rows = []
    for n in range(400):
        long_ = n % 2 == 0
        for month in (2, 8):
            rows.append(row(dt.date(2025, month, 1 + n % 28), 9 if long_ else 1, "J189" if long_ else "A009",
                            age=70 if long_ else 30))
        rows.append(row(dt.date(2026, 2, 1 + n % 28), 9 if long_ else 1, "J189" if long_ else "A009"))
    result = model.train(model.labelled(stays(spark, rows), SPLIT), max_rows=10_000, max_iter=30)
    assert result["metrics"]["auc"] > 0.95
    assert result["metrics"]["largest_difference"] < 1e-6
    answer = predict.predict(result, dict(age="70", sex="F", urgent="true", specialty="CLINICAL", diagnosis="J18.9",
                                          procedure="P1", hospital="H1"))
    assert answer["probability"] > 0.8 and 0 <= answer["baseline"] <= 1


def test_a_request_is_checked():
    trained = dict(rates=dict(overall=0.4, specialty={}, diagnosis={}, procedure={}, hospital={}), network=None)
    for bad in (dict(age="-1"), dict(age="x"), dict(sex="Z"), dict(specialty="MAGIC"), dict(diagnosis="99")):
        values = dict(age="50", sex="F", urgent="true", specialty="CLINICAL", diagnosis="J18") | bad
        with pytest.raises(ValueError):
            predict.predict(trained, values)
    assert "CLINICAL" in rules.SPECIALTIES.values()
