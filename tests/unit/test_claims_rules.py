"""Rules that turn a published hospital stay into a typed one, or say why it cannot be used."""
import datetime as dt

import pytest

from spark.claims import rules

STAY = dict(CNES="2077485", ESPEC="03", IDENT="1", CAR_INT="02", SEXO="3", COD_IDADE="4", IDADE="65",
            DT_INTER="20260310", DT_SAIDA="20260317", DIAG_PRINC="J189", DIAGSEC1="I10", DIAGSEC2="", PROC_SOLIC="0303140151",
            PROC_REA="0303140151", UTI_MES_TO="2", VAL_TOT="1234.50", VAL_UTI="500.00", COBRANCA="12", MORTE="0")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[1]").appName("claims-rules")
               .config("spark.sql.ansi.enabled", "true").config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield session
    session.stop()


def typed(spark, **change):
    row = {name: "" for name in rules.SOURCE} | STAY | change
    schema = ", ".join(f"{name} string" for name in row)
    return rules.typed(spark.createDataFrame([tuple(row.values())], schema)).first().asDict()


def test_a_stay_is_typed_and_decoded(spark):
    row = typed(spark)
    assert row["reasons"] == []
    assert (row["hospital"], row["specialty"], row["urgent"], row["sex"], row["age"]) == ("2077485", "CLINICAL", True, "F", 65)
    assert (row["admitted_on"], row["discharged_on"], row["stay_days"]) == (dt.date(2026, 3, 10), dt.date(2026, 3, 17), 7)
    assert (row["diagnosis"], row["diagnosis_group"], row["other_diagnoses"]) == ("J189", "respiratory", ["I10"])
    assert (row["procedure_code"], row["icu_days"], row["cost"], row["icu_cost"]) == ("0303140151", 2, 1234.5, 500.0)
    assert (row["ending"], row["died"]) == ("HOME", False)


@pytest.mark.parametrize("change, reason", [
    (dict(CNES=""), "MISSING_HOSPITAL"), (dict(CNES="20"), "INVALID_HOSPITAL"),
    (dict(DIAG_PRINC=""), "MISSING_DIAGNOSIS"), (dict(DIAG_PRINC="9999"), "INVALID_DIAGNOSIS"),
    (dict(IDADE="200"), "INVALID_AGE"), (dict(IDADE="x"), "INVALID_AGE"), (dict(COD_IDADE="0"), "INVALID_AGE"),
    (dict(SEXO="0"), "INVALID_SEX"), (dict(DT_INTER="20261399"), "INVALID_ADMISSION_DATE"),
    (dict(DT_SAIDA=""), "INVALID_DISCHARGE_DATE"), (dict(DT_SAIDA="20260301"), "DISCHARGE_BEFORE_ADMISSION"),
    (dict(VAL_TOT="-1"), "INVALID_COST"), (dict(MORTE="7"), "INVALID_DEATH_FLAG"),
    (dict(IDENT="5"), "LONG_STAY_CONTINUATION")])
def test_a_bad_value_is_named(spark, change, reason):
    assert typed(spark, **change)["reasons"] == [reason]


def test_every_problem_of_a_row_is_reported(spark):
    assert set(typed(spark, CNES="", IDADE="200")["reasons"]) == {"MISSING_HOSPITAL", "INVALID_AGE"}


@pytest.mark.parametrize("unit, value, years", [("2", "20", 0), ("3", "11", 0), ("4", "0", 0), ("5", "03", 103)])
def test_age_units(spark, unit, value, years):
    row = typed(spark, COD_IDADE=unit, IDADE=value)
    assert (row["age"], row["reasons"]) == (years, [])


@pytest.mark.parametrize("code, ending", [("12", "HOME"), ("16", "LEFT"), ("27", "NEW_RECORD"), ("31", "TRANSFER"),
                                          ("41", "DEATH"), ("51", "ADMINISTRATIVE"), ("61", "HOME"), ("65", "DEATH"),
                                          ("99", "OTHER")])
def test_ending_follows_the_official_table(spark, code, ending):
    assert typed(spark, COBRANCA=code)["ending"] == ending


def test_an_admission_is_checked_without_the_fields_of_the_discharge(spark):
    row = {name: "" for name in rules.SOURCE} | {name: STAY[name] for name in rules.AT_ADMISSION}
    frame = spark.createDataFrame([tuple(row.values())], ", ".join(f"{n} string" for n in row))
    result = rules.typed(frame, admission_only=True).first()
    assert result["reasons"] == [] and result["discharged_on"] is None and result["stay_days"] is None


def test_the_admission_holds_nothing_that_is_known_only_later():
    later = {"DT_SAIDA", "DIAS_PERM", "PROC_REA", "UTI_MES_TO", "MARCA_UTI", "VAL_TOT", "VAL_UTI", "COBRANCA", "MORTE"}
    assert not later & set(rules.AT_ADMISSION)
