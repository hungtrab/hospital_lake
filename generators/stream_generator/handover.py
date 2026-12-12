"""Hand the legacy system's open visits and patients over to the live simulator (T0).

The batch dataset is the legacy system's export. At T0 its visits that are
still open (no discharge time) become live visits with the same encounter and
patient IDs: each gets a free bed in the simulator's resource calendar, an
ADMISSION at T0, and a BED_RELEASED and DISCHARGE after a remaining stay drawn
from the hospital profile. The simulator's outbox sends them through Kafka like
every other event. The patients of the same group can come back later as new
visits (``DailyService`` reuses their IDs, see ``returning_patients``).

Input is tab separated on stdin, one record per line:

    V  encounter_id  patient_id  encounter_type  department  admission_time
    P  patient_id

``python -m scripts.k8s handover`` selects the lines from Silver through Trino.
Event IDs derive from the encounter ID, so running the handover again adds
nothing. A visit whose ward has no free bed is reported and not handed over.

    python -m generators.stream_generator.handover --state-dir /state < handover.tsv
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
import logging
import os
import random
import sys

from generators.stream_generator.provincial import HOSPITALS

LOG = logging.getLogger(__name__)
SCHEMA = """
CREATE TABLE IF NOT EXISTS handover_visits (
    encounter_id TEXT PRIMARY KEY, patient_id TEXT NOT NULL, department TEXT NOT NULL,
    bed_id TEXT NOT NULL, handed_over_at TEXT NOT NULL, discharge_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS returning_patients (
    patient_id TEXT PRIMARY KEY, visit_id TEXT);
"""
BED_TYPES = {"icu", "inpatient", "emergency"}


def parse(lines):
    """(visits, patients) from the TSV records; malformed input fails loudly."""
    visits, patients = [], []
    for number, line in enumerate(lines, 1):
        fields = line.rstrip("\r\n").split("\t")
        if fields == [""]:
            continue
        if fields[0] == "V" and len(fields) == 6 and all(fields):
            visits.append(dict(zip(("encounter_id", "patient_id", "encounter_type", "department",
                                    "admission_time"), fields[1:])))
        elif fields[0] == "P" and len(fields) == 2 and fields[1]:
            patients.append(fields[1])
        else:
            raise ValueError(f"line {number}: expected a V record with 5 fields or a P record with 1")
    return visits, patients


def free_bed(calendar, blocked, hospital, ward, now):
    for i in range(1, hospital.beds[ward] + 1):
        bed = f"{ward}-B{i:03}"
        if bed not in blocked and calendar.get(bed, 0) <= now:
            return bed
    return None


def hand_over(service, visits, patients, now=None):
    """Enqueue the handover; return counts. Idempotent per encounter ID."""
    from generators.stream_generator.daily_service import iso

    now = now or datetime.now(timezone.utc)
    hospital = HOSPITALS.get(service.profile)
    if hospital is None:
        raise ValueError("the handover needs a simulator profile with beds")
    counts = dict(visits=len(visits), handed_over=0, already=0, no_bed=0, skipped_type=0, patients=0)
    with closing(service.connect()) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT value FROM settings WHERE key='resource_calendar'").fetchone()
        calendar = json.loads(row[0]) if row else {}
        blocked = {r[0] for r in db.execute("SELECT bed_id FROM manual_visits WHERE bed_id IS NOT NULL")}
        for visit in sorted(visits, key=lambda v: v["encounter_id"]):
            ward, encounter = visit["department"], visit["encounter_id"]
            if visit["encounter_type"] not in BED_TYPES or ward not in hospital.beds:
                counts["skipped_type"] += 1
                continue
            if db.execute("SELECT 1 FROM handover_visits WHERE encounter_id=?", (encounter,)).fetchone():
                counts["already"] += 1
                continue
            bed = free_bed(calendar, blocked, hospital, ward, now.timestamp())
            if bed is None:
                counts["no_bed"] += 1
                continue
            rng = random.Random(f"handover:{encounter}")
            if visit.get("discharge_time"):     # known from the real admission; overdue ones leave now
                discharge = max(now, datetime.fromisoformat(visit["discharge_time"])).timestamp()
            else:
                discharge = now.timestamp() + rng.triangular(*hospital.stay_days) * 86400
            calendar[bed] = discharge
            patient = visit["patient_id"]
            base = dict(patient_id=patient, encounter_id=encounter, department=ward)
            at, leave = iso(now), iso(datetime.fromtimestamp(discharge, timezone.utc))
            events = [
                ("ADMISSION", at, dict(base, encounter_type=visit["encounter_type"],
                                       handover_from="legacy", legacy_admission_time=visit["admission_time"])),
                ("BED_ASSIGNED", at, dict(base, bed_id=bed)),
                ("BED_RELEASED", leave, dict(base, bed_id=bed)),
                ("DISCHARGE", leave, base),
            ]
            service._enqueue(db, [dict(event_id=f"HO-{encounter}-{n:02}", event_type=kind, event_time=time,
                                       source="hospital-simulator", version=1, payload=payload)
                                  for n, (kind, time, payload) in enumerate(events, 1)])
            db.execute("INSERT INTO handover_visits VALUES (?,?,?,?,?,?)",
                       (encounter, patient, ward, bed, at, leave))
            counts["handed_over"] += 1
        db.execute("INSERT OR REPLACE INTO settings VALUES ('resource_calendar', ?)", (json.dumps(calendar),))
        open_patients = {v["patient_id"] for v in visits}
        before = db.execute("SELECT count(*) FROM returning_patients").fetchone()[0]
        db.executemany("INSERT OR IGNORE INTO returning_patients(patient_id) VALUES (?)",
                       [(p,) for p in sorted(set(patients) - open_patients)])
        counts["patients"] = db.execute("SELECT count(*) FROM returning_patients").fetchone()[0] - before
    return counts


def from_history(uri, patients):
    """Open visits with their real end, and up to ``patients`` patients, of a history batch on MinIO.

    ``uri``: the landing directory of the batch (``spark/batch/generate_distributed.py``).
    """
    import pyarrow.parquet as pq

    from generators.hospital_model import object_store

    base, store = uri.split("://", 1)[1].rstrip("/"), object_store()
    rows = pq.read_table(f"{base}/open_visits", filesystem=store).to_pylist()
    visits = [{key: value.isoformat() if isinstance(value, datetime) else value for key, value in row.items()}
              for row in rows]
    files = sorted(f.path for f in store.get_file_info(_selector(f"{base}/patients")) if f.path.endswith(".parquet"))
    known = [p for p in pq.read_table(files[-1], columns=["patient_id"], filesystem=store)["patient_id"].to_pylist() if p]
    return visits, random.Random(0).sample(sorted(set(known)), min(patients, len(set(known))))


def _selector(path):
    from pyarrow import fs

    return fs.FileSelector(path)


def main(argv=None) -> int:
    from generators.stream_generator.daily_service import service_from_environment

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--state-dir", default=os.environ.get("HOSPITAL_STATE_DIR", "/state"))
    parser.add_argument("--history", help="s3a:// landing directory of a history batch, instead of records on stdin")
    parser.add_argument("--patients", type=int, default=5000, help="with --history: patients who can come back")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    visits, patients = from_history(args.history, args.patients) if args.history else parse(sys.stdin)
    service = service_from_environment(args.state_dir)
    counts = hand_over(service, visits, patients)
    LOG.info(json.dumps({"component": "handover", **counts}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
