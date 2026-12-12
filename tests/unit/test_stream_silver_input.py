"""Local Spark tests for the nightly stream adapter (spark/batch/stream_silver_input.py)."""

import importlib.util
import json
import random
import unittest
from datetime import datetime, timedelta, timezone

from spark.common.normalization import CANONICAL_DEPARTMENTS, SPECIALTY_DEPARTMENTS

CUTOFF = datetime(2026, 12, 12, tzinfo=timezone.utc)
INGESTED = datetime(2026, 12, 11, 23, 0, tzinfo=timezone.utc)
RAW_DDL = ("_kafka_topic STRING, _kafka_partition INT, _kafka_offset BIGINT, _kafka_timestamp TIMESTAMP, "
           "raw_payload BINARY, _source STRING, _ingested_at TIMESTAMP, _batch_id BIGINT, _event_id STRING, "
           "_schema_version INT, event_time TIMESTAMP")
BRONZE_COLUMNS = {
    "patients": ["patient_id", "gender", "birth_year", "city", "full_name", "national_id", "created_at"],
    "encounters": ["encounter_id", "patient_id", "encounter_type", "department", "admission_time",
                   "discharge_time", "status", "diagnosis_code", "urgent", "sim_admission_time",
                   "sim_discharge_time", "sim_speed"],
    "lab_results": ["lab_result_id", "patient_id", "encounter_id", "test_code", "test_name", "result_value",
                    "unit", "reference_low", "reference_high", "is_abnormal", "measured_at"],
    "medications": ["medication_id", "patient_id", "encounter_id", "drug_name", "dose", "dose_unit", "route",
                    "start_time", "end_time"],
    "vitals": ["measurement_id", "patient_id", "encounter_id", "heart_rate", "spo2", "systolic_bp",
               "diastolic_bp", "temperature", "measured_at"],
    "bed_events": ["event_id", "patient_id", "encounter_id", "department", "bed_id", "event_type", "event_time"],
}
LINEAGE = ["_source", "_ingested_at", "_batch_id", "_event_id", "_schema_version"]


def iso(at):
    return at.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def event(event_id, kind, at, source="hospital-simulator", **payload):
    return dict(event_id=event_id, event_type=kind, event_time=iso(at), source=source, version=1, payload=payload)


def outpatient_visit(visit="V1", start=datetime(2026, 12, 11, 2, 0, tzinfo=timezone.utc),
                     specialty="Tiêu hóa", age=40, lab=None):
    base = dict(patient_id=f"P-{visit}", encounter_id=f"E-{visit}", specialty=specialty,
                age_years=age, condition_group=specialty)
    events = [event(f"{visit}-01", "PATIENT_REGISTERED", start, **base, full_name="Nguyễn Văn A",
                    national_id="001200000001"),
              event(f"{visit}-02", "VITAL_MEASUREMENT", start + timedelta(minutes=5), **base, heart_rate=80,
                    spo2=98, systolic_bp=120, diastolic_bp=80, temperature=36.8),
              event(f"{visit}-03", "CONSULTATION_STARTED", start + timedelta(minutes=20), **base, room_id="OP-01")]
    if lab is not None:
        events.append(event(f"{visit}-04", "LAB_RESULT", start + timedelta(minutes=40), **base, test_code="GLU",
                            test_name="Glucose", unit="mmol/L", result_value=lab, reference_low=3.9,
                            reference_high=6.1))
    events.append(event(f"{visit}-09", "OUTPATIENT_COMPLETED", start + timedelta(minutes=50), **base))
    return events


def inpatient_visit(visit="V2", start=datetime(2026, 12, 11, 20, 0, tzinfo=timezone.utc), stay_hours=10):
    base = dict(patient_id=f"P-{visit}", encounter_id=f"E-{visit}", specialty="Tim mạch", age_years=70,
                condition_group="Tim mạch")
    admitted = start + timedelta(hours=1)
    left = admitted + timedelta(hours=stay_hours)
    return [event(f"{visit}-01", "PATIENT_REGISTERED", start, **base, full_name="Trần Thị B", national_id="0012"),
            event(f"{visit}-02", "CONSULTATION_STARTED", start + timedelta(minutes=20), **base),
            event(f"{visit}-03", "ADMISSION", admitted, **base, department="CARDIOLOGY", encounter_type="inpatient"),
            event(f"{visit}-04", "BED_ASSIGNED", admitted, **base, department="CARDIOLOGY", bed_id="CARDIOLOGY-B001"),
            event(f"{visit}-05", "BED_RELEASED", left, **base, department="CARDIOLOGY", bed_id="CARDIOLOGY-B001"),
            event(f"{visit}-06", "DISCHARGE", left, **base, department="CARDIOLOGY")]


def manual_admission(encounter="E-MAN-1", undone=False, at=datetime(2026, 12, 11, 3, 0, tzinfo=timezone.utc)):
    base = dict(patient_id="P-MAN-1", encounter_id=encounter, department="ICU")
    events = [event(f"MAN-{encounter}-0000000001-0", "PATIENT_REGISTERED", at, "hospital-manual", **base,
                    registration_time=iso(at), full_name="Lê C", national_id="0013"),
              event(f"MAN-{encounter}-0000000001-1", "ADMISSION", at, "hospital-manual", **base,
                    encounter_type="icu"),
              event(f"MAN-{encounter}-0000000001-2", "BED_ASSIGNED", at, "hospital-manual", **base, bed_id="ICU-B001")]
    if undone:
        later = at + timedelta(minutes=3)
        events += [event(f"MAN-{encounter}-0000000002-0", "BED_RELEASED", later, "hospital-manual", **base,
                         bed_id="ICU-B001", correction="admission_entered_in_error"),
                   event(f"MAN-{encounter}-0000000002-1", "DISCHARGE", later, "hospital-manual", **base,
                         correction="admission_entered_in_error")]
    return events


def handover_visit(encounter="E000000001", patient="P000000001",
                   legacy="2026-08-30 14:22:10.000000 UTC", discharged=True):
    at = datetime(2026, 12, 10, 1, 0, tzinfo=timezone.utc)
    leave = at + timedelta(days=1)
    base = dict(patient_id=patient, encounter_id=encounter, department="INTERNAL_MEDICINE")
    events = [event(f"HO-{encounter}-01", "ADMISSION", at, **base, encounter_type="inpatient",
                    handover_from="legacy", legacy_admission_time=legacy),
              event(f"HO-{encounter}-02", "BED_ASSIGNED", at, **base, bed_id="INTERNAL_MEDICINE-B001")]
    if discharged:
        events += [event(f"HO-{encounter}-03", "BED_RELEASED", leave, **base, bed_id="INTERNAL_MEDICINE-B001"),
                   event(f"HO-{encounter}-04", "DISCHARGE", leave, **base)]
    return events


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class StreamSilverInputTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import os
        import time

        from pyspark.sql import SparkSession

        # collect() turns timestamps into naive local datetimes; the assertions are in UTC.
        os.environ["TZ"] = "UTC"
        time.tzset()

        cls.spark = (SparkSession.builder.master("local[2]").appName("stream-silver-input-test")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, events):
        rows = [("hospital.events", 0, offset, INGESTED, bytearray(json.dumps(body).encode()), "kafka", INGESTED,
                 1, body.get("event_id"), 1,
                 datetime.fromisoformat(body["event_time"].replace("Z", "+00:00")) if body.get("event_time") else None)
                for offset, body in enumerate(events)]
        return self.spark.createDataFrame(rows, RAW_DDL)

    def frames(self, events, batch_patients=()):
        from spark.batch.stream_silver_input import stream_frames

        known = self.spark.createDataFrame([(p,) for p in batch_patients], "patient_id STRING")
        return stream_frames(self.raw(events), CUTOFF, known)

    @staticmethod
    def rows(frame):
        return sorted((row.asDict() for row in frame.collect()), key=lambda r: json.dumps(r, default=str))

    def test_every_generator_specialty_maps(self):
        from generators.stream_generator import hanoi_mix
        from generators.stream_generator.provincial import HOSPITALS

        specialties = {"Cấp cứu"} | {name for hospital in HOSPITALS.values() for name, _ in hospital.clinics}
        specialties |= {name for name, *_ in hanoi_mix.OUTPATIENT} | {name for name, _ in hanoi_mix.ED}
        for name in specialties:
            self.assertIn(SPECIALTY_DEPARTMENTS.get(name), CANONICAL_DEPARTMENTS, name)

    def test_frames_have_bronze_columns_and_lineage(self):
        frames = self.frames(outpatient_visit(lab=5.2) + inpatient_visit())
        for name, columns in BRONZE_COLUMNS.items():
            extra = ["_handover"] if name == "encounters" else []
            self.assertEqual(getattr(frames, name).columns, columns + LINEAGE + extra, name)

    def test_outpatient_visit(self):
        frames = self.frames(outpatient_visit())
        [encounter] = self.rows(frames.encounters)
        start = datetime(2026, 12, 11, 2, 0)
        self.assertEqual((encounter["encounter_type"], encounter["department"], encounter["status"]),
                         ("outpatient", "INTERNAL_MEDICINE", "discharged"))
        self.assertEqual(encounter["admission_time"], start + timedelta(minutes=20))
        self.assertEqual(encounter["discharge_time"], start + timedelta(minutes=50))
        self.assertEqual(encounter["_event_id"], "V1-03")
        [patient] = self.rows(frames.patients)
        self.assertIsNone(patient["gender"])
        self.assertEqual((patient["birth_year"], patient["full_name"], patient["created_at"]),
                         (2026 - 40, "Nguyễn Văn A", start))
        [vital] = self.rows(frames.vitals)
        self.assertEqual((vital["measurement_id"], vital["heart_rate"], vital["spo2"]), ("V1-02", 80, 98.0))

    def test_patient_demographics_from_payload_when_present(self):
        at = datetime(2026, 12, 11, 5, 0, tzinfo=timezone.utc)
        base = dict(patient_id="PS000000001", encounter_id="ES000000001")
        events = [event("u-1", "PATIENT_REGISTERED", at, patient_id="PS000000001", gender="F", birth_year=1960,
                        city="Hanoi", full_name="Phạm D", national_id="0014"),
                  event("u-2", "ADMISSION", at, **base, encounter_type="emergency", department="ER")]
        frames = self.frames(events)
        [patient] = self.rows(frames.patients)
        self.assertEqual((patient["gender"], patient["birth_year"], patient["city"]), ("F", 1960, "Hanoi"))
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["encounter_type"], encounter["department"]), ("emergency", "ER"))

    def test_emergency_visit_without_admission_is_outpatient_in_emergency(self):
        frames = self.frames(outpatient_visit(specialty="Cấp cứu"))
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["encounter_type"], encounter["department"]), ("outpatient", "EMERGENCY"))

    def test_facts_and_simulated_times_of_a_visit(self):
        start = datetime(2026, 12, 11, 1, 0, tzinfo=timezone.utc)
        events = inpatient_visit(start=start, stay_hours=1)
        simulated = {"V2-03": start, "V2-05": start + timedelta(hours=100), "V2-06": start + timedelta(hours=100)}
        for body in events:
            body["payload"].update(diagnosis_code="I21", urgent=True, sim_speed=200,
                                   sim_time=iso(simulated.get(body["event_id"], start)))
        home = outpatient_visit("V9", specialty="Cấp cứu")
        for body in home:
            body["payload"].update(visit_type="emergency", care_department="EMERGENCY", urgent=True)
        rows = {r["encounter_id"]: r for r in self.rows(self.frames(events + home).encounters)}
        fast = rows["E-V2"]
        self.assertEqual((fast["diagnosis_code"], fast["urgent"], fast["sim_speed"]), ("I21", True, 200))
        self.assertEqual(fast["sim_discharge_time"] - fast["sim_admission_time"], timedelta(hours=100))
        self.assertEqual(fast["discharge_time"] - fast["admission_time"], timedelta(hours=1))
        self.assertEqual((rows["E-V9"]["encounter_type"], rows["E-V9"]["department"]), ("emergency", "EMERGENCY"))
        self.assertIsNone(rows["E-V9"]["sim_speed"])

    def test_inpatient_visit_open_at_cutoff(self):
        frames = self.frames(inpatient_visit(start=datetime(2026, 12, 11, 20, 0, tzinfo=timezone.utc), stay_hours=10))
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["encounter_type"], encounter["department"], encounter["status"]),
                         ("inpatient", "CARDIOLOGY", "admitted"))
        self.assertIsNone(encounter["discharge_time"])
        self.assertEqual(encounter["admission_time"], datetime(2026, 12, 11, 21, 0))
        self.assertEqual([(r["event_type"], r["bed_id"]) for r in self.rows(frames.bed_events)],
                         [("assigned", "CARDIOLOGY-B001")])

    def test_inpatient_visit_discharged_before_cutoff(self):
        frames = self.frames(inpatient_visit(start=datetime(2026, 12, 10, 1, 0, tzinfo=timezone.utc), stay_hours=5))
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["status"], encounter["discharge_time"]), ("discharged", datetime(2026, 12, 10, 7, 0)))
        self.assertEqual(sorted(r["event_type"] for r in self.rows(frames.bed_events)), ["assigned", "released"])

    def test_glucose_converted(self):
        frames = self.frames(outpatient_visit(lab=5.2))
        [lab] = self.rows(frames.lab_results)
        self.assertEqual((lab["lab_result_id"], lab["unit"], lab["test_code"]), ("V1-04", "mg/dL", "GLU"))
        self.assertAlmostEqual(lab["result_value"], round(5.2 * 18.016, 2))
        self.assertAlmostEqual(lab["reference_low"], round(3.9 * 18.016, 2))
        self.assertAlmostEqual(lab["reference_high"], round(6.1 * 18.016, 2))
        self.assertIsNone(lab["is_abnormal"])

    def test_duplicates_and_cutoff(self):
        visit = outpatient_visit()
        late = event("V9-01", "PATIENT_REGISTERED", CUTOFF, patient_id="P-V9", encounter_id="E-V9", specialty="Nhi")
        frames = self.frames(visit + [visit[1], late])
        self.assertEqual(frames.report["duplicate_events"], 1)
        self.assertEqual(len(self.rows(frames.vitals)), 1)
        self.assertEqual([r["patient_id"] for r in self.rows(frames.patients)], ["P-V1"])

    def test_unknown_specialty_kept_for_quarantine(self):
        frames = self.frames(outpatient_visit(specialty="Khoa lạ"))
        [encounter] = self.rows(frames.encounters)
        self.assertEqual(encounter["department"], "Khoa lạ")

    def test_visit_not_started_before_cutoff_is_deferred(self):
        visit = outpatient_visit(start=datetime(2026, 12, 11, 23, 50, tzinfo=timezone.utc))
        frames = self.frames(visit)
        self.assertEqual(self.rows(frames.encounters), [])
        self.assertEqual(self.rows(frames.vitals), [])
        self.assertEqual(frames.report["deferred_encounters"], 1)
        self.assertEqual(len(self.rows(frames.patients)), 1)

    def test_undone_manual_admission_dropped(self):
        frames = self.frames(manual_admission(undone=True) + outpatient_visit())
        self.assertEqual([r["encounter_id"] for r in self.rows(frames.encounters)], ["E-V1"])
        self.assertEqual(self.rows(frames.bed_events), [])
        self.assertEqual([r["patient_id"] for r in self.rows(frames.patients)], ["P-V1"])
        self.assertEqual(frames.report["dropped_corrections"], 1)

    def test_manual_admission_kept(self):
        frames = self.frames(manual_admission())
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["encounter_type"], encounter["department"], encounter["status"]),
                         ("icu", "ICU", "admitted"))
        [patient] = self.rows(frames.patients)
        self.assertIsNone(patient["birth_year"])

    def test_undone_transfer_dropped_with_the_transfer_it_undoes(self):
        at = datetime(2026, 12, 11, 4, 0, tzinfo=timezone.utc)
        base = dict(patient_id="P-MAN-1", encounter_id="E-MAN-1")
        moves = [event("MAN-E-MAN-1-0000000002-0", "TRANSFER", at, "hospital-manual", **base, department="SURGERY",
                       from_bed_id="ICU-B001", to_bed_id="SURGERY-B001", from_department="ICU"),
                 event("MAN-E-MAN-1-0000000003-0", "TRANSFER", at + timedelta(minutes=2), "hospital-manual", **base,
                       department="ICU", from_bed_id="SURGERY-B001", to_bed_id="ICU-B002", from_department="SURGERY",
                       correction="transfer_entered_in_error")]
        frames = self.frames(manual_admission() + moves)
        self.assertEqual([r["event_type"] for r in self.rows(frames.bed_events)], ["assigned"])
        self.assertEqual(frames.report["dropped_corrections"], 1)

    def test_transfer_kept(self):
        at = datetime(2026, 12, 11, 4, 0, tzinfo=timezone.utc)
        move = event("MAN-E-MAN-1-0000000002-0", "TRANSFER", at, "hospital-manual", patient_id="P-MAN-1",
                     encounter_id="E-MAN-1", department="SURGERY", from_bed_id="ICU-B001", to_bed_id="SURGERY-B001",
                     from_department="ICU")
        frames = self.frames(manual_admission() + [move])
        transferred = [r for r in self.rows(frames.bed_events) if r["event_type"] == "transferred"]
        self.assertEqual([(r["bed_id"], r["department"]) for r in transferred], [("SURGERY-B001", "SURGERY")])

    def test_handover_uses_legacy_admission_time(self):
        frames = self.frames(handover_visit(), batch_patients=["P000000001"])
        [encounter] = self.rows(frames.encounters)
        self.assertEqual(encounter["admission_time"], datetime(2026, 8, 30, 14, 22, 10))
        self.assertEqual(encounter["discharge_time"], datetime(2026, 12, 11, 1, 0))
        self.assertEqual((encounter["status"], encounter["_handover"], encounter["_event_id"]),
                         ("discharged", True, "HO-E000000001-01"))
        self.assertEqual([r.encounter_id for r in frames.handover_ids.collect()], ["E000000001"])
        self.assertEqual(frames.report["handover_encounters"], 1)

    def test_returning_batch_patient_not_emitted(self):
        frames = self.frames(handover_visit(discharged=False), batch_patients=["P000000001"])
        self.assertEqual(self.rows(frames.patients), [])
        [encounter] = self.rows(frames.encounters)
        self.assertEqual(encounter["status"], "admitted")

    def test_lineage_columns(self):
        frames = self.frames(outpatient_visit())
        [encounter] = self.rows(frames.encounters)
        self.assertEqual((encounter["_source"], encounter["_batch_id"], encounter["_schema_version"]),
                         ("stream", "stream-2026-12-12", 1))
        self.assertEqual(encounter["_ingested_at"], INGESTED.replace(tzinfo=None))
        self.assertFalse(encounter["_handover"])

    def test_unparseable_events_are_counted_not_fatal(self):
        frames = self.frames(outpatient_visit() + [{"event_type": "ADMISSION"}])
        self.assertEqual(frames.report["unparseable_events"], 1)
        self.assertEqual(len(self.rows(frames.encounters)), 1)

    def test_stray_event_naming_another_patient_keeps_the_visit_clinical_rows(self):
        visit = outpatient_visit()
        stray = event("V1-05", "VITAL_MEASUREMENT", datetime(2026, 12, 11, 2, 30, tzinfo=timezone.utc),
                      patient_id="P-OTHER", encounter_id="E-V1", heart_rate=90)
        frames = self.frames(visit + [stray])
        self.assertEqual([r["encounter_id"] for r in self.rows(frames.encounters)], ["E-V1"])
        # Both vitals reach Silver, where the mismatching one is quarantined (ENCOUNTER_PATIENT_MISMATCH).
        self.assertEqual(sorted(r["measurement_id"] for r in self.rows(frames.vitals)), ["V1-02", "V1-05"])
        self.assertEqual(frames.report["deferred_encounters"], 0)

    def test_empty_raw_table_gives_empty_frames(self):
        frames = self.frames([])
        for name in BRONZE_COLUMNS:
            self.assertEqual(self.rows(getattr(frames, name)), [], name)
        self.assertEqual((frames.report["raw_rows"], frames.report["handover_encounters"]), (0, 0))

    def test_rebuild_is_pure(self):
        rng = random.Random(7)
        events = outpatient_visit(lab=8.5) + inpatient_visit() + handover_visit() + manual_admission(undone=True)
        rng.shuffle(events)
        first, second = self.frames(events), self.frames(list(reversed(events)))
        for name in BRONZE_COLUMNS:
            self.assertEqual(self.rows(getattr(first, name)), self.rows(getattr(second, name)), name)


if __name__ == "__main__":
    unittest.main()
