"""One set of rules for a published hospital stay, used by the batch jobs and by the stream.

Input: the text columns of the SIH/SUS "RD" files. Output: typed columns and `reasons`, the list of
everything wrong with the row (empty for a usable one). Codes follow the DATASUS tables LEITOS, CARATEND
and SAIDAPERM (TAB_SIH.zip).
"""
from __future__ import annotations

from spark.common.icd10 import CHAPTERS

SECONDARY = tuple(f"DIAGSEC{n}" for n in range(1, 10))
AT_ADMISSION = ("CNES", "ESPEC", "IDENT", "CAR_INT", "SEXO", "COD_IDADE", "IDADE", "DT_INTER", "DIAG_PRINC",
                "PROC_SOLIC")
AT_DISCHARGE = ("DT_SAIDA", *SECONDARY, "PROC_REA", "UTI_MES_TO", "VAL_TOT", "VAL_UTI", "COBRANCA", "MORTE")
SOURCE = AT_ADMISSION + AT_DISCHARGE

SPECIALTIES = {"01": "SURGICAL", "02": "OBSTETRIC", "03": "CLINICAL", "04": "CHRONIC", "05": "PSYCHIATRY",
               "06": "TUBERCULOSIS", "07": "PEDIATRIC", "08": "REHABILITATION",
               **{f"{code:02d}": "DAY_HOSPITAL" for code in range(9, 15)}}
ENDINGS = {"HOME": ("11", "12", "13", "14", "15", "17", "18", "19", "61", "62", "63", "64"), "LEFT": ("16",),
           "NEW_RECORD": tuple(str(code) for code in range(21, 29)), "TRANSFER": ("29", "31", "32"),
           "DEATH": ("41", "42", "43", "65", "66", "67"), "ADMINISTRATIVE": ("51",)}
OLDEST = 120
NOT_AN_ERROR = ("LONG_STAY_CONTINUATION",)


def _lookup(column, table, default):
    from pyspark.sql import functions as F

    result = F.lit(default)
    for label, codes in table.items():
        result = F.when(column.isin(*codes), F.lit(label)).otherwise(result)
    return result


def _diagnosis_group(code):
    from pyspark.sql import functions as F

    head, result = F.substring(code, 1, 3), F.lit("other")
    for first, last, name in CHAPTERS:
        result = F.when(head.between(first, last), F.lit(name)).otherwise(result)
    return result


def typed(frame, *, admission_only: bool = False):
    """The frame with typed columns and `reasons`; admission_only ignores what a discharge adds."""
    from pyspark.sql import functions as F

    text = {name: F.trim(F.coalesce(F.col(name), F.lit(""))) for name in SOURCE}

    def whole(name):
        return F.when(text[name].rlike(r"^[0-9]{1,9}$"), text[name].cast("int"))

    def money(name):
        return F.when(text[name].rlike(r"^-?[0-9]+(\.[0-9]+)?$"), text[name].cast("double"))

    def day(name):
        return F.when(text[name].rlike(r"^[0-9]{8}$"), F.to_date(F.try_to_timestamp(text[name], F.lit("yyyyMMdd"))))

    unit, number = text["COD_IDADE"], whole("IDADE")
    age = F.when(unit.isin("2", "3"), F.lit(0) * number).when(unit == "4", number).when(unit == "5", number + 100)
    later = not admission_only
    frame = (frame
        .withColumn("hospital", text["CNES"])
        .withColumn("specialty", _lookup(text["ESPEC"], _by_label(SPECIALTIES), "OTHER"))
        .withColumn("urgent", text["CAR_INT"] != "01")
        .withColumn("sex", F.when(text["SEXO"] == "1", "M").when(text["SEXO"] == "3", "F"))
        .withColumn("age", age)
        .withColumn("admitted_on", day("DT_INTER"))
        .withColumn("diagnosis", text["DIAG_PRINC"])
        .withColumn("diagnosis_group", _diagnosis_group(text["DIAG_PRINC"]))
        .withColumn("requested_procedure", text["PROC_SOLIC"])
        .withColumn("discharged_on", day("DT_SAIDA"))
        .withColumn("other_diagnoses", F.filter(F.array(*(text[name] for name in SECONDARY)),
                                                lambda code: ~code.isin("", "0000", "0")))
        .withColumn("procedure_code", text["PROC_REA"])
        .withColumn("icu_days", whole("UTI_MES_TO"))
        .withColumn("cost", money("VAL_TOT"))
        .withColumn("icu_cost", money("VAL_UTI"))
        .withColumn("ending", _lookup(text["COBRANCA"], ENDINGS, "OTHER"))
        .withColumn("died", F.when(text["MORTE"] == "1", True).when(text["MORTE"] == "0", False)))
    frame = frame.withColumn("stay_days", F.datediff("discharged_on", "admitted_on"))
    checks = [
        (text["CNES"] == "", "MISSING_HOSPITAL"),
        ((text["CNES"] != "") & ~text["CNES"].rlike(r"^[0-9]{7}$"), "INVALID_HOSPITAL"),
        (text["DIAG_PRINC"] == "", "MISSING_DIAGNOSIS"),
        ((text["DIAG_PRINC"] != "") & ~text["DIAG_PRINC"].rlike(r"^[A-Z][0-9]{2}[0-9X]?$"), "INVALID_DIAGNOSIS"),
        (F.col("age").isNull() | (F.col("age") > OLDEST), "INVALID_AGE"),
        (F.col("sex").isNull(), "INVALID_SEX"),
        (F.col("admitted_on").isNull(), "INVALID_ADMISSION_DATE"),
        (text["IDENT"] == "5", "LONG_STAY_CONTINUATION"),
    ]
    if later:
        checks += [
            (F.col("discharged_on").isNull(), "INVALID_DISCHARGE_DATE"),
            (F.col("stay_days") < 0, "DISCHARGE_BEFORE_ADMISSION"),
            (F.col("cost").isNull() | (F.col("cost") < 0), "INVALID_COST"),
            (F.col("died").isNull(), "INVALID_DEATH_FLAG"),
        ]
    reasons = F.filter(F.array(*(F.when(wrong, F.lit(name)) for wrong, name in checks)), lambda name: name.isNotNull())
    return frame.withColumn("reasons", reasons)


def _by_label(codes):
    table: dict[str, list[str]] = {}
    for code, label in codes.items():
        table.setdefault(label, []).append(code)
    return table
