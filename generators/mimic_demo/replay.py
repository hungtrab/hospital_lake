"""Replay the real MIMIC-IV demo admissions into Kafka as hospital events.

A hospital information system emits a feed of admissions, transfers, lab results,
vitals, medication orders and discharges. We do not have a live feed, so this
replays the recorded one: every event comes from a row of the public MIMIC-IV
Clinical Database Demo (converted by generators.mimic_demo.convert), in the order
and with the spacing it happened, compressed by --speed.

Each admission keeps its own real timeline. Admissions are started --gap-seconds
apart, because MIMIC shifts every patient to a different (fake) year, so the
original calendar dates cannot be interleaved. event_time is the replay time;
the original timestamp is kept in payload.source_time.

    python -m generators.mimic_demo.replay --input-dir data/generated/mimic-iv-demo \
        --speed 3600 --gap-seconds 20 --bootstrap-servers localhost:9092
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable

import pandas as pd

LOG = logging.getLogger(__name__)
SOURCE = "mimic-iv-demo-replay"
NAMESPACE = uuid.UUID("6f1d6e0a-1c0b-4c55-9a43-5d3c2b1f0e11")


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _f(value):
    return None if pd.isna(value) else float(value)


def build_events(tables: dict[str, pd.DataFrame]) -> list[tuple[pd.Timestamp, str, str, dict, str]]:
    """Return (source_time, event_type, patient_id, payload, source_key) for every row."""
    events = []
    enc = tables["encounters"].set_index("encounter_id")

    def add(ts, kind, patient, payload, key):
        events.append((pd.Timestamp(ts), kind, patient, payload, key))

    for row in tables["lab_results"].itertuples():
        add(row.measured_at, "LAB_RESULT", row.patient_id, {
            "patient_id": row.patient_id, "encounter_id": row.encounter_id, "test_code": row.test_code,
            "test_name": row.test_name, "result_value": _f(row.result_value), "unit": row.unit,
            "reference_low": _f(row.reference_low), "reference_high": _f(row.reference_high),
            "is_abnormal": bool(row.is_abnormal)}, row.lab_result_id)
    for row in tables["vitals"].itertuples():
        add(row.measured_at, "VITAL_MEASUREMENT", row.patient_id, {
            "patient_id": row.patient_id, "encounter_id": row.encounter_id,
            "heart_rate": int(row.heart_rate), "spo2": _f(row.spo2), "systolic_bp": int(row.systolic_bp),
            "diastolic_bp": int(row.diastolic_bp), "temperature": _f(row.temperature)}, row.measurement_id)
    for row in tables["medications"].itertuples():
        add(row.start_time, "MEDICATION_ORDER", row.patient_id, {
            "patient_id": row.patient_id, "encounter_id": row.encounter_id, "drug_name": row.drug_name,
            "dose": _f(row.dose), "dose_unit": row.dose_unit, "route": row.route}, row.medication_id)

    beds = tables["bed_events"].sort_values(["encounter_id", "event_time", "event_id"])
    previous: dict[str, str] = {}
    for row in beds.itertuples():
        ids = {"patient_id": row.patient_id, "encounter_id": row.encounter_id, "department": row.department}
        if row.event_type == "assigned" or row.encounter_id not in previous:
            add(row.event_time, "BED_ASSIGNED", row.patient_id, {**ids, "bed_id": row.bed_id}, row.event_id)
        elif row.event_type == "transferred":
            add(row.event_time, "TRANSFER", row.patient_id,
                {**ids, "from_bed_id": previous[row.encounter_id], "to_bed_id": row.bed_id}, row.event_id)
        else:
            add(row.event_time, "BED_RELEASED", row.patient_id,
                {**ids, "bed_id": previous[row.encounter_id]}, row.event_id)
        previous[row.encounter_id] = row.bed_id

    # Admission first and discharge last within each encounter, even when a lab was
    # drawn in the emergency department before the admission was registered.
    by_encounter: dict[str, list] = {}
    for ev in events:
        by_encounter.setdefault(ev[3]["encounter_id"], []).append(ev[0])
    last_department = beds.groupby("encounter_id").department.last()
    patients = tables["patients"].set_index("patient_id")
    registered = set()
    for encounter_id, row in enc.sort_values("admission_time").iterrows():
        times = by_encounter.get(encounter_id, [])
        start = min([row.admission_time, *times])
        end = max([row.discharge_time, *times]) if pd.notna(row.discharge_time) else None
        if row.patient_id not in registered:
            registered.add(row.patient_id)
            p = patients.loc[row.patient_id]
            add(start - pd.Timedelta(seconds=2), "PATIENT_REGISTERED", row.patient_id, {
                "patient_id": row.patient_id, "gender": p.gender, "birth_year": int(p.birth_year),
                "full_name": p.full_name, "national_id": p.national_id},
                f"reg-{row.patient_id}")
        add(start - pd.Timedelta(seconds=1), "ADMISSION", row.patient_id, {
            "patient_id": row.patient_id, "encounter_id": encounter_id,
            "encounter_type": row.encounter_type, "department": row.department}, f"adm-{encounter_id}")
        if end is not None:
            add(end + pd.Timedelta(seconds=1), "DISCHARGE", row.patient_id, {
                "patient_id": row.patient_id, "encounter_id": encounter_id,
                "department": last_department.get(encounter_id, row.department)}, f"dis-{encounter_id}")
    return events


def schedule(events, *, speed: float, gap_seconds: float) -> list[tuple[float, str, str, dict, str]]:
    """Replay offsets (seconds): admission k starts at k * gap; inside it, real spacing / speed."""
    encounter_start: dict[str, pd.Timestamp] = {}
    first_encounter: dict[str, str] = {}
    for ts, kind, patient, payload, _ in events:
        key = payload.get("encounter_id")
        if key:
            encounter_start[key] = min(ts, encounter_start.get(key, ts))
    for key, start in sorted(encounter_start.items(), key=lambda item: item[1]):
        patient = next(p for _, _, p, pl, _ in events if pl.get("encounter_id") == key)
        first_encounter.setdefault(patient, key)
    order = {key: i for i, key in enumerate(sorted(encounter_start, key=encounter_start.get))}
    out = []
    for ts, kind, patient, payload, key in events:
        # A registration has no encounter: place it with the patient's first admission.
        encounter = payload.get("encounter_id") or first_encounter[patient]
        offset = order[encounter] * gap_seconds + (ts - encounter_start[encounter]).total_seconds() / speed
        out.append((max(offset, 0.0), ts, kind, patient, {**payload, "source_time": _iso(ts.to_pydatetime())}, key))
    # Ties (spacing compressed below the clock resolution) keep the real order.
    out.sort(key=lambda item: (item[0], item[1], item[5]))
    return [(offset, kind, patient, payload, key) for offset, _, kind, patient, payload, key in out]


def envelope(kind: str, payload: dict, key: str, event_time: datetime) -> bytes:
    body = {"event_id": str(uuid.uuid5(NAMESPACE, f"{SOURCE}/{key}")), "event_type": kind,
            "event_time": _iso(event_time), "source": SOURCE, "version": 1, "payload": payload}
    return json.dumps(body, separators=(",", ":"), sort_keys=True).encode()


def replay(planned, send: Callable[[str, bytes], None], *, now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
           sleep: Callable[[float], None] = time.sleep, max_events: int | None = None) -> Counter:
    stats: Counter = Counter()
    started = now()
    for offset, kind, patient, payload, key in planned[:max_events]:
        due = started + timedelta(seconds=offset)
        wait = (due - now()).total_seconds()
        if wait > 0:
            sleep(wait)
        send(patient, envelope(kind, payload, key, max(due, now()) if wait > 0 else now()))
        stats[kind] += 1
        if sum(stats.values()) % 1000 == 0:
            LOG.info(json.dumps({"component": "mimic_replay", "events_sent": sum(stats.values())}))
    return stats


def load(input_dir: Path) -> dict[str, pd.DataFrame]:
    names = ("patients", "encounters", "lab_results", "medications", "vitals", "bed_events")
    missing = [n for n in names if not (input_dir / f"{n}.parquet").exists()]
    if missing:
        raise SystemExit(f"missing {missing} under {input_dir}; run make mimic-convert")
    return {n: pd.read_parquet(input_dir / f"{n}.parquet") for n in names}


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input-dir", type=Path, default=Path("data/generated/mimic-iv-demo"))
    parser.add_argument("--speed", type=float, default=3600.0, help="source seconds per replay second")
    parser.add_argument("--gap-seconds", type=float, default=20.0, help="replay seconds between admission starts")
    parser.add_argument("--max-events", type=int)
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"))
    parser.add_argument("--topic", default=(os.environ.get("KAFKA_TOPICS") or "hospital.events").split(",")[0])
    parser.add_argument("--dry-run", action="store_true", help="print the schedule instead of sending")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    if args.speed <= 0 or args.gap_seconds < 0:
        parser.error("--speed must be > 0 and --gap-seconds >= 0")
    planned = schedule(build_events(load(args.input_dir)), speed=args.speed, gap_seconds=args.gap_seconds)
    LOG.info(json.dumps({"component": "mimic_replay", "planned_events": len(planned),
                         "replay_seconds": round(planned[-1][0], 1) if planned else 0,
                         "types": dict(Counter(p[1] for p in planned))}))
    if args.dry_run:
        for offset, kind, patient, payload, _ in planned[:args.max_events]:
            sys.stdout.write(json.dumps({"offset_s": round(offset, 3), "event_type": kind, "patient": patient,
                                         "encounter": payload.get("encounter_id")}) + "\n")
        return 0
    if not args.bootstrap_servers:
        parser.error("--bootstrap-servers or KAFKA_BOOTSTRAP_SERVERS is required")
    from generators.stream_generator.producer import kafka_sender
    send, producer, failures = kafka_sender(args.bootstrap_servers, args.topic)
    try:
        stats = replay(planned, send, max_events=args.max_events)
    finally:
        producer.flush()
        producer.close()
    LOG.info(json.dumps({"component": "mimic_replay", "status": "done", "sent": dict(stats), "send_failures": dict(failures)}))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
