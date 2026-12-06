import json

import pandas as pd
import pyarrow.parquet as pq

from generators.batch_generator.schemas import ENTITY_SCHEMAS
from generators.mimic_demo.convert import convert, department, write


def tiny_tables():
    return {
        "patients": pd.DataFrame({"subject_id": [1], "gender": ["F"], "anchor_age": [60], "anchor_year": [2150]}),
        "admissions": pd.DataFrame({"subject_id": [1], "hadm_id": [10], "admission_type": ["EW EMER."],
                                    "admittime": ["2150-01-01 08:00:00"], "dischtime": ["2150-01-05 12:00:00"]}),
        "transfers": pd.DataFrame({
            "subject_id": [1, 1, 1, 1], "hadm_id": [10.0, 10.0, 10.0, 10.0], "transfer_id": [1, 2, 3, 4],
            "eventtype": ["ED", "admit", "transfer", "discharge"],
            "careunit": ["Emergency Department", "Medicine", "Medical Intensive Care Unit (MICU)", None],
            "intime": ["2150-01-01 07:00:00", "2150-01-01 08:00:00", "2150-01-02 09:00:00", "2150-01-05 12:00:00"]}),
        "labevents": pd.DataFrame({
            "labevent_id": [100, 101, 102], "subject_id": [1, 1, 1], "hadm_id": [10.0, None, 10.0],
            "itemid": [50983, 50983, 99999], "charttime": ["2150-01-02 06:00:00"] * 3, "valuenum": [130.0, 140.0, 1.0],
            "ref_range_lower": [135.0, 135.0, 0.0], "ref_range_upper": [145.0, 145.0, 2.0], "flag": ["abnormal", None, None]}),
        "prescriptions": pd.DataFrame({
            "subject_id": [1, 1], "hadm_id": [10, 10], "pharmacy_id": [7, 8], "drug": ["Heparin", "Insulin"],
            "dose_val_rx": ["5000", "1-10"], "dose_unit_rx": ["UNIT", "UNIT"], "route": ["SC", "SC"],
            "starttime": ["2150-01-01 10:00:00"] * 2, "stoptime": ["2150-01-04 10:00:00"] * 2}),
        "chartevents": pd.DataFrame({
            "subject_id": [1] * 6, "hadm_id": [10.0] * 6,
            "charttime": ["2150-01-02 08:00:00"] * 5 + ["2150-01-02 09:00:00"],
            "itemid": [220045, 220277, 220179, 220180, 223761, 220045],
            "valuenum": [88.0, 97.0, 120.0, 70.0, 98.6, 90.0]}),
    }


def test_department_mapping_covers_icu_ed_and_wards():
    assert department("Medical Intensive Care Unit (MICU)") == "ICU"
    assert department("Coronary Care Unit (CCU)") == "ICU"
    assert department("Emergency Department Observation") == "EMERGENCY"
    assert department("Medicine/Cardiology") == "CARDIOLOGY"
    assert department("Med/Surg/Trauma") == "SURGERY"
    assert department("Neurology") == "INTERNAL_MEDICINE"
    assert department("Discharge Lounge") is None
    assert department(float("nan")) is None


def test_convert_maps_entities_and_counts_exclusions():
    out, excluded = convert(tiny_tables())
    enc = out["encounters"].iloc[0]
    assert enc.encounter_id == "MIMIC-E10" and enc.patient_id == "MIMIC-P1"
    assert enc.department == "INTERNAL_MEDICINE"  # first ward after the ED
    assert enc.encounter_type == "emergency" and enc.status == "discharged"
    assert out["patients"].iloc[0].birth_year == 2090
    # Only the sodium result inside the admission survives; units become mmol/L.
    assert list(out["lab_results"].test_code) == ["NA"]
    assert list(out["lab_results"].unit) == ["mmol/L"]
    assert excluded["lab_results_outside_admission"] == 1
    # The "1-10" range dose is not numeric and is excluded, not guessed.
    assert list(out["medications"].drug_name) == ["Heparin"]
    assert excluded["medications_without_numeric_dose_or_route"] == 1
    # Fahrenheit is converted; the 09:00 timestamp lacks four measures.
    vital = out["vitals"].iloc[0]
    assert vital.temperature == 37.0 and vital.heart_rate == 88
    assert excluded["vital_timestamps_missing_a_measure"] == 1
    # Discharge keeps the last unit; ED rows are not bed events.
    beds = out["bed_events"]
    assert list(beds.event_type) == ["assigned", "transferred", "released"]
    assert list(beds.department) == ["INTERNAL_MEDICINE", "ICU", "ICU"]


def test_write_matches_the_batch_source_contract(tmp_path):
    manifest = write(*convert(tiny_tables()), tmp_path)
    for entity, schema in ENTITY_SCHEMAS.items():
        assert pq.read_schema(tmp_path / f"{entity}.parquet").equals(schema), entity
    assert manifest["rows"]["encounters"] == 1
    assert json.loads((tmp_path / "_manifest.json").read_text())["source"] == "mimic-iv-demo-2.2"


def test_replay_keeps_each_admission_in_real_order():
    from generators.mimic_demo.replay import build_events, envelope, schedule
    from datetime import datetime, timezone
    out, _ = convert(tiny_tables())
    planned = schedule(build_events(out), speed=3600, gap_seconds=10)
    kinds = [p[1] for p in planned]
    assert kinds[0] == "PATIENT_REGISTERED" and kinds[1] == "ADMISSION" and kinds[-1] == "DISCHARGE"
    assert {"LAB_RESULT", "MEDICATION_ORDER", "VITAL_MEASUREMENT", "TRANSFER", "BED_RELEASED"} <= set(kinds)
    offsets = [p[0] for p in planned]
    assert offsets == sorted(offsets) and offsets[-1] < 200  # ~4.2 days / 3600
    transfer = next(p[3] for p in planned if p[1] == "TRANSFER")
    assert transfer["from_bed_id"] != transfer["to_bed_id"] and transfer["department"] == "ICU"
    # Stable event IDs: a resend inside the watermark is deduplicated downstream.
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    first = json.loads(envelope("ADMISSION", {"patient_id": "x"}, "adm-1", when))
    again = json.loads(envelope("ADMISSION", {"patient_id": "x"}, "adm-1", when))
    assert first["event_id"] == again["event_id"] and first["version"] == 1
