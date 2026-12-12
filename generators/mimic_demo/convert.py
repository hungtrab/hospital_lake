"""Convert the public MIMIC-IV Clinical Database Demo into the batch source contract.

The demo (100 de-identified patients, ODbL, https://physionet.org/content/mimic-iv-demo/2.2/)
is mapped onto the six entities in generators/batch_generator/schemas.py, so the
existing Bronze -> Silver -> Gold jobs process it unchanged.

    python -m generators.mimic_demo.convert --input-dir data/raw/mimic-iv-demo \
        --output-dir data/generated/mimic-iv-demo

Only mapping-level exclusions happen here (rows that cannot be expressed in the
contract, e.g. lab results without a hospital admission). Every exclusion is
counted in _manifest.json; data-quality checks stay in Silver.
MIMIC dates are shifted per patient into 2100-2200 and are kept as published.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from generators.batch_generator.schemas import ENTITY_SCHEMAS
from generators.identity import full_name, national_id

SOURCE = "mimic-iv-demo-2.2"
FILES = {
    "patients": "hosp/patients.csv.gz", "admissions": "hosp/admissions.csv.gz",
    "transfers": "hosp/transfers.csv.gz", "labevents": "hosp/labevents.csv.gz",
    "prescriptions": "hosp/prescriptions.csv.gz", "chartevents": "icu/chartevents.csv.gz",
}
# MIMIC itemid -> (test_code, unit in our contract). K/uL equals 10^9/L and
# mEq/L equals mmol/L for monovalent ions, so values are copied unchanged.
LAB_ITEMS = {
    50931: ("GLU", "Glucose", "mg/dL"), 51222: ("HGB", "Hemoglobin", "g/dL"),
    51301: ("WBC", "White Blood Cell Count", "10^9/L"), 50983: ("NA", "Sodium", "mmol/L"),
    50971: ("K", "Potassium", "mmol/L"), 50912: ("CREA", "Creatinine", "mg/dL"),
    50813: ("LACT", "Lactate", "mmol/L"),
}
VITAL_ITEMS = {220045: "heart_rate", 220277: "spo2", 220179: "systolic_bp",
               220180: "diastolic_bp", 223761: "temperature_f", 223762: "temperature"}


def department(careunit) -> str | None:
    """Map a MIMIC care unit to one of the five canonical departments."""
    if not isinstance(careunit, str) or careunit in ("Unknown", "Discharge Lounge"):
        return None
    unit = careunit.lower()
    if "intensive care" in unit or "(ccu)" in unit or "sicu" in unit or "micu" in unit:
        return "ICU"
    if "emergency" in unit:
        return "EMERGENCY"
    if "cardi" in unit or "coronary" in unit:
        return "CARDIOLOGY"
    if any(word in unit for word in ("surg", "trauma", "pacu", "vascular", "transplant")):
        return "SURGERY"
    return "INTERNAL_MEDICINE"


def _ts(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce").dt.tz_localize("UTC")


def _pid(subject) -> str:
    return f"MIMIC-P{int(subject)}"


def _eid(hadm) -> str:
    return f"MIMIC-E{int(hadm)}"


def convert(tables: dict[str, pd.DataFrame]) -> tuple[dict[str, pd.DataFrame], dict]:
    excluded: dict[str, int] = {}
    adm = tables["admissions"].copy()
    adm["admittime"], adm["dischtime"] = _ts(adm.admittime), _ts(adm.dischtime)
    hadm = set(adm.hadm_id.astype(int))

    pat = tables["patients"].copy()
    first_seen = adm.groupby("subject_id").admittime.min()
    patients = pd.DataFrame({
        "patient_id": pat.subject_id.map(_pid),
        "gender": pat.gender,
        "birth_year": (pat.anchor_year - pat.anchor_age).astype("int32"),
        "city": None,
        "full_name": pat.subject_id.map(lambda s: full_name(_pid(s))),
        "national_id": pat.subject_id.map(lambda s: national_id(_pid(s))),
        "created_at": pat.subject_id.map(first_seen),
    })

    tr = tables["transfers"].copy()
    tr["intime"] = _ts(tr.intime)
    tr["department"] = tr.careunit.map(department)
    # Admitting department: the first ward after the emergency department; admissions
    # that never left the ED (observation stays) keep EMERGENCY.
    mapped = tr[tr.hadm_id.notna() & tr.department.notna()].sort_values("intime")
    ward = (mapped[mapped.department != "EMERGENCY"].groupby("hadm_id").department.first()
            .combine_first(mapped.groupby("hadm_id").department.first()))
    encounters = pd.DataFrame({
        "encounter_id": adm.hadm_id.map(_eid),
        "patient_id": adm.subject_id.map(_pid),
        "encounter_type": adm.admission_type.str.contains("EMER").map({True: "emergency", False: "inpatient"}),
        "department": adm.hadm_id.map(ward),
        "admission_time": adm.admittime,
        "discharge_time": adm.dischtime,
        "status": "discharged",
        "diagnosis_code": None,  # ICD-9 and ICD-10 are mixed in the demo: not mapped
        "urgent": None,
    })

    # Bed movements: admit/transfer start a stay in a unit, discharge ends it in the last unit.
    beds = tr[tr.hadm_id.notna() & tr.eventtype.isin(["admit", "transfer", "discharge"])].sort_values(["hadm_id", "intime"]).copy()
    beds["department"] = beds.groupby("hadm_id").department.ffill()
    beds["unit"] = beds.groupby("hadm_id").careunit.ffill()
    before = len(beds)
    beds = beds[beds.department.notna()]
    excluded["bed_events_without_unit"] = before - len(beds)
    bed_events = pd.DataFrame({
        "event_id": "MIMIC-B" + beds.transfer_id.astype(str),
        "patient_id": beds.subject_id.map(_pid),
        "encounter_id": beds.hadm_id.map(_eid),
        "department": beds.department,
        "bed_id": beds.department + "-" + beds.unit.str.replace(r"[^A-Za-z]+", "", regex=True).str[:16],
        "event_type": beds.eventtype.map({"admit": "assigned", "transfer": "transferred", "discharge": "released"}),
        "event_time": beds.intime,
    })

    lab = tables["labevents"]
    lab = lab[lab.itemid.isin(LAB_ITEMS.keys())].copy()
    excluded["lab_results_outside_admission"] = int(lab.hadm_id.isna().sum())
    lab = lab[lab.hadm_id.notna()]
    meta = lab.itemid.map(LAB_ITEMS)
    lab_results = pd.DataFrame({
        "lab_result_id": "MIMIC-L" + lab.labevent_id.astype(str),
        "patient_id": lab.subject_id.map(_pid),
        "encounter_id": lab.hadm_id.map(_eid),
        "test_code": meta.str[0], "test_name": meta.str[1],
        "result_value": lab.valuenum.astype(float), "unit": meta.str[2],
        "reference_low": lab.ref_range_lower.astype(float),
        "reference_high": lab.ref_range_upper.astype(float),
        "is_abnormal": lab.flag.eq("abnormal"),
        "measured_at": _ts(lab.charttime),
    })

    rx = tables["prescriptions"].copy()
    rx["dose"] = pd.to_numeric(rx.dose_val_rx, errors="coerce")
    usable = rx.hadm_id.isin(hadm) & rx.dose.notna() & rx.dose_unit_rx.notna() & rx.route.notna()
    excluded["medications_without_numeric_dose_or_route"] = int((~usable).sum())
    rx = rx[usable].reset_index(drop=True)
    medications = pd.DataFrame({
        "medication_id": [f"MIMIC-M{subject}-{pharmacy}-{i}" for i, (subject, pharmacy)
                          in enumerate(zip(rx.subject_id, rx.pharmacy_id))],
        "patient_id": rx.subject_id.map(_pid),
        "encounter_id": rx.hadm_id.map(_eid),
        "drug_name": rx.drug, "dose": rx.dose, "dose_unit": rx.dose_unit_rx,
        "route": rx.route.str.lower(),
        "start_time": _ts(rx.starttime), "end_time": _ts(rx.stoptime),
    })

    ch = tables["chartevents"]
    ch = ch[ch.itemid.isin(VITAL_ITEMS.keys()) & ch.hadm_id.notna()].copy()
    ch["name"] = ch.itemid.map(VITAL_ITEMS)
    wide = ch.pivot_table(index=["subject_id", "hadm_id", "charttime"], columns="name",
                          values="valuenum", aggfunc="first").reset_index()
    if "temperature_f" in wide:
        celsius = (wide["temperature_f"] - 32.0) * 5.0 / 9.0
        wide["temperature"] = wide.get("temperature", pd.Series(index=wide.index, dtype=float)).fillna(celsius)
    complete = wide[["heart_rate", "spo2", "systolic_bp", "diastolic_bp", "temperature"]].notna().all(axis=1)
    excluded["vital_timestamps_missing_a_measure"] = int((~complete).sum())
    wide = wide[complete].reset_index(drop=True)
    vitals = pd.DataFrame({
        "measurement_id": [f"MIMIC-V{int(h)}-{i}" for i, h in enumerate(wide.hadm_id)],
        "patient_id": wide.subject_id.map(_pid),
        "encounter_id": wide.hadm_id.map(_eid),
        "heart_rate": wide.heart_rate.round().astype("int32"),
        "spo2": wide.spo2.astype(float),
        "systolic_bp": wide.systolic_bp.round().astype("int32"),
        "diastolic_bp": wide.diastolic_bp.round().astype("int32"),
        "temperature": wide.temperature.round(1),
        "measured_at": _ts(wide.charttime),
    })

    out = {"patients": patients, "encounters": encounters, "lab_results": lab_results,
           "medications": medications, "vitals": vitals, "bed_events": bed_events}
    return out, excluded


def write(out: dict[str, pd.DataFrame], excluded: dict, output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for entity, frame in out.items():
        schema = ENTITY_SCHEMAS[entity]
        table = pa.Table.from_pandas(frame[schema.names], schema=schema, preserve_index=False)
        pq.write_table(table, output_dir / f"{entity}.parquet")
        counts[entity] = table.num_rows
    manifest = {"format": "parquet", "source": SOURCE, "license": "ODbL 1.0",
                "rows": counts, "mapping_exclusions": excluded}
    (output_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data/raw/mimic-iv-demo"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/generated/mimic-iv-demo"))
    args = parser.parse_args()
    missing = [name for name in FILES.values() if not (args.input_dir / name).exists()]
    if missing:
        raise SystemExit(f"missing MIMIC-IV demo files under {args.input_dir}: {missing}; run make mimic-download")
    tables = {key: pd.read_csv(args.input_dir / name, low_memory=False) for key, name in FILES.items()}
    print(json.dumps(write(*convert(tables), args.output_dir), indent=2))


if __name__ == "__main__":
    main()
