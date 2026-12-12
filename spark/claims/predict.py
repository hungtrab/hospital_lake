"""Long-stay probability of one admission, without Spark (the website uses it)."""
from __future__ import annotations

import json

from spark.claims.rules import OLDEST, SPECIALTIES
from spark.common.icd10 import CHAPTERS, category, diagnosis_group
from spark.ml.mlp_export import probability

INPUTS = ("age", "sex", "urgent", "specialty", "diagnosis", "diagnosis_group", "requested_procedure", "hospital")
WARDS = tuple(sorted(set(SPECIALTIES.values()))) + ("OTHER",)
GROUPS = tuple(sorted({name for _, _, name in CHAPTERS})) + ("other",)
RATES = ("diagnosis", "procedure", "hospital")


def vector(rates: dict, age: int, sex: str, urgent: bool, specialty: str, diagnosis: str, procedure: str,
           hospital: str) -> list[float]:
    """Must stay equal to spark/claims/model.py `features`."""
    known = {"diagnosis": category(diagnosis), "procedure": procedure, "hospital": hospital}
    return [age / 50.0 - 1.0, float(sex == "M"), float(urgent), *(float(specialty == w) for w in WARDS),
            *(float(diagnosis_group(diagnosis) == g) for g in GROUPS),
            *(4.0 * rates[name].get(known[name], rates["overall"]) - 2.0 for name in RATES)]


def load(uri: str) -> dict:
    from generators.hospital_model import object_store

    with object_store().open_input_stream(uri.split("://", 1)[1]) as stream:
        return json.loads(stream.read())


def options(model: dict) -> dict:
    rates = model["rates"]
    return dict(specialties=[w for w in WARDS if w in rates["specialty"]], examples=model.get("examples", []))


def predict(model: dict, values: dict) -> dict:
    try:
        age = int(values.get("age", ""))
    except ValueError:
        raise ValueError("Tuổi phải là một số nguyên.") from None
    if not 0 <= age <= OLDEST:
        raise ValueError(f"Tuổi phải từ 0 đến {OLDEST}.")
    sex, specialty = values.get("sex"), values.get("specialty")
    if sex not in ("F", "M"):
        raise ValueError("Giới tính không hợp lệ.")
    if specialty not in WARDS:
        raise ValueError("Chuyên khoa không hợp lệ.")
    diagnosis = category(values.get("diagnosis"))
    if diagnosis is None:
        raise ValueError("Mã bệnh ICD-10 không hợp lệ. Ví dụ: J18.9")
    rates, procedure, hospital = model["rates"], values.get("procedure", ""), values.get("hospital", "")
    inputs = vector(rates, age, sex, values.get("urgent") == "true", specialty, diagnosis, procedure, hospital)
    return dict(probability=probability(model["network"], inputs),
                baseline=rates["specialty"].get(specialty, rates["overall"]),
                diagnosis_rate=rates["diagnosis"].get(diagnosis), diagnosis=diagnosis)
