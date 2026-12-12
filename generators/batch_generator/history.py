"""History of the simulated hospital for a range of days, from the shared model.

Every planned visit of ``generators.hospital_model`` becomes one encounter. Labs, medications
and vital signs are simulated from plausible ranges and say nothing about the stay. The result
has the same six entities and source files as the uniform generator in ``generate.py``, which
stays for small local runs and the website's Demo page.
"""
from __future__ import annotations

from collections import defaultdict
import datetime as dt
from pathlib import Path
import random

import pyarrow as pa
import pyarrow.parquet as pq

from generators.batch_generator.generate import (DEFAULT_CONFIG, ENCOUNTER_PROFILES, GeneratorConfig, _append,
                                                 _empty_columns, _uniform_time, generate_bed_events,
                                                 generate_medications, generate_vitals, inject_defects)
from generators.batch_generator.schemas import CITIES, ENTITY_SCHEMAS, LAB_TESTS
from generators.hospital_model import LOCAL, Templates, Visit, day_plan
from generators.identity import identity

# Share of outpatient visits made by somebody seen before in the same range of days (assumption:
# the source has no patient number across admissions).
RETURNING_SHARE = 0.3
PATIENTS_PER_SHARD = 500_000
# Visits still open at the end of the history, with the end the model gave them. The hospital does not
# know it yet, so it stays out of the six entities; the live simulator needs it to discharge them.
OPEN_VISITS = pa.schema([("encounter_id", pa.string()), ("patient_id", pa.string()), ("encounter_type", pa.string()),
                         ("department", pa.string()), ("admission_time", pa.timestamp("us", tz="UTC")),
                         ("discharge_time", pa.timestamp("us", tz="UTC"))])


def _config(seed: int, shard: int, end: dt.datetime) -> GeneratorConfig:
    return GeneratorConfig.from_yaml(DEFAULT_CONFIG, seed=seed * 10_007 + shard, end_date=end, start_date="2000-01-01",
                                     patients=PATIENTS_PER_SHARD, patient_offset=shard * PATIENTS_PER_SHARD,
                                     id_prefix=f"{shard:04d}")


class _People:
    """New patients, and returning ones who are free again."""

    def __init__(self, cfg: GeneratorConfig, patients: dict):
        self._cfg, self._patients = cfg, patients
        self._rng = random.Random(cfg.seed + 40_000)
        self._left: dict[str, list[tuple[str, dt.datetime, str]]] = defaultdict(list)

    def of(self, visit: Visit) -> tuple[str, str]:
        """(patient_id, diagnosis): a returning patient comes back for the diagnosis they left with."""
        known = self._left[visit.gender]
        if visit.encounter_type == "outpatient" and known and self._rng.random() < RETURNING_SHARE:
            position = self._rng.randrange(len(known))
            patient, free, diagnosis = known[position]
            if free <= visit.arrival:
                known[position] = known[-1]
                known.pop()
                return patient, diagnosis
        number = len(self._patients["patient_id"]) + 1
        if number > self._cfg.patients:
            raise ValueError("too many patients for one shard; use fewer days per shard")
        patient = f"P{self._cfg.patient_offset + number:08d}"
        _append(self._patients, patient_id=patient, gender=visit.gender, birth_year=visit.arrival.year - visit.age,
                city=self._rng.choice(CITIES), **identity(patient), created_at=visit.arrival)
        return patient, visit.diagnosis_code

    def left(self, patient: str, gender: str, end: dt.datetime, diagnosis: str) -> None:
        self._left[gender].append((patient, end + dt.timedelta(hours=1), diagnosis))


def _labs(cfg: GeneratorConfig, encounters: dict) -> dict:
    labs = _empty_columns(ENTITY_SCHEMAS["lab_results"])
    rng = random.Random(cfg.seed + 50_000)
    for encounter, patient, kind, start, stop in zip(*(encounters[name] for name in (
            "encounter_id", "patient_id", "encounter_type", "admission_time", "discharge_time"))):
        _, _, _, least, most = ENCOUNTER_PROFILES[kind]
        spread = 1.5 if kind == "icu" else 1.0
        for _ in range(rng.randint(least, most)):
            test = rng.choice(LAB_TESTS)
            value = round(max(0.01, rng.gauss(test.mean, test.std * spread)), 2)
            _append(labs, lab_result_id=f"L{cfg.id_prefix}{len(labs['lab_result_id']) + 1:010d}", patient_id=patient,
                    encounter_id=encounter, test_code=test.code, test_name=test.name, result_value=value,
                    unit=test.unit, reference_low=test.reference_low, reference_high=test.reference_high,
                    is_abnormal=not test.reference_low <= value <= test.reference_high,
                    measured_at=_uniform_time(rng, start, stop or cfg.end_date))
    return labs


def generate_days(templates: Templates, first: dt.date, last: dt.date, *, history_end: dt.date, seed: int, shard: int,
                  scale: int = 1, open_visits: list | None = None) -> dict[str, dict[str, list]]:
    """Clean columns of the six entities for the visits arriving from ``first`` to ``last`` (inclusive).

    ``history_end``: last local day of the whole history; later discharges are not known yet.
    ``open_visits`` collects those visits with their later end (rows of ``OPEN_VISITS``).
    """
    end = dt.datetime.combine(history_end + dt.timedelta(days=1), dt.time(), LOCAL).astimezone(dt.timezone.utc)
    cfg = _config(seed, shard, end)
    patients = _empty_columns(ENTITY_SCHEMAS["patients"])
    encounters = _empty_columns(ENTITY_SCHEMAS["encounters"])
    people = _People(cfg, patients)
    for offset in range((last - first).days + 1):
        for visit in day_plan(templates, first + dt.timedelta(days=offset), seed, scale):
            patient, diagnosis = people.of(visit)
            still_here = visit.end > end
            _append(encounters, encounter_id=f"E{cfg.id_prefix}{len(encounters['encounter_id']) + 1:09d}",
                    patient_id=patient, encounter_type=visit.encounter_type, department=visit.department,
                    admission_time=visit.arrival, discharge_time=None if still_here else visit.end,
                    status="admitted" if still_here else "discharged", diagnosis_code=diagnosis,
                    urgent=visit.urgent)
            if still_here and open_visits is not None:
                open_visits.append(dict(encounter_id=encounters["encounter_id"][-1], patient_id=patient,
                                        encounter_type=visit.encounter_type, department=visit.department,
                                        admission_time=visit.arrival, discharge_time=visit.end))
            if not still_here:
                people.left(patient, visit.gender, visit.end, diagnosis)
    return {"patients": patients, "encounters": encounters, "lab_results": _labs(cfg, encounters),
            "medications": generate_medications(cfg, encounters), "vitals": generate_vitals(cfg, encounters),
            "bed_events": generate_bed_events(cfg, encounters)}


def write_days(templates: Templates, first: dt.date, last: dt.date, *, history_end: dt.date, seed: int, shard: int,
               output_dir: Path, scale: int = 1) -> dict[str, int]:
    """One Parquet file per entity, with the raw-data defects of ``generate.py``; returns the row counts."""
    still_open: list[dict] = []
    data = generate_days(templates, first, last, history_end=history_end, seed=seed, shard=shard, scale=scale,
                         open_visits=still_open)
    pq.write_table(pa.Table.from_pylist(still_open, schema=OPEN_VISITS), Path(output_dir) / "open_visits.parquet")
    inject_defects(_config(seed, shard, dt.datetime.combine(history_end, dt.time(), LOCAL)), data)
    rows = {}
    for name, schema in ENTITY_SCHEMAS.items():
        table = pa.Table.from_pydict(data.pop(name), schema=schema)
        pq.write_table(table, Path(output_dir) / f"{name}.parquet")
        rows[name] = table.num_rows
    return rows
