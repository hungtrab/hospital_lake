"""One hospital for the history, the live stream and the load tests.

Real: the admissions. Each one copies a real, de-identified admission from Brazil (see
``generators/real_admissions``): its date, stay in days, age, sex, diagnosis, ward and urgency.

Simulated: the hour of arrival and discharge, and every visit that does not stay. Emergency
visits that go home follow the daily number of urgent admissions, outpatient visits that of
planned ones, so both keep the real week and season. Their age, sex and diagnosis are copied
from an admission of the same day.

Dates are hospital local time (UTC+7, as everywhere in this project).
"""
from __future__ import annotations

from collections.abc import Iterable
import datetime as dt
from pathlib import Path
import random
from typing import NamedTuple

LOCAL = dt.timezone(dt.timedelta(hours=7))
# 263,000 admissions of 1,940,000 visits, the published annual figures the live simulator already
# uses (docs/hospital-profile.md).
ADMISSION_SHARE = 263000 / 1940000
# Share of emergency visits that are admitted (same source as hanoi_mix.admission_probability).
EMERGENCY_ADMITTED = 0.2837
REPLAY = dt.timedelta(days=364)                      # 52 weeks: the same weekday in the same season
# Arrival weights by local hour: (start, end, planned, emergency). Shape of hanoi_mix.TIME_BANDS.
HOURS = ((0, 5, 0, 9), (5, 7, 19, 6), (7, 10, 54, 15), (10, 12, 18, 11), (12, 13, 0, 5), (13, 17, 7, 22),
         (17, 20, 2, 17), (20, 22, 0, 9), (22, 24, 0, 6))
# ICD-10 chapters: (first code, last code, name).
CHAPTERS = (("A00", "B99", "infectious"), ("C00", "D48", "neoplasms"), ("D50", "D89", "blood"),
            ("E00", "E90", "endocrine"), ("F00", "F99", "mental"), ("G00", "G99", "nervous"),
            ("H00", "H95", "eye_ear"), ("I00", "I99", "circulatory"), ("J00", "J99", "respiratory"),
            ("K00", "K93", "digestive"), ("L00", "L99", "skin"), ("M00", "M99", "musculoskeletal"),
            ("N00", "N99", "genitourinary"), ("O00", "O99", "pregnancy"), ("S00", "T98", "injury"),
            ("U00", "U99", "infectious"))


class Template(NamedTuple):
    """The facts of one real admission."""
    admitted_on: dt.date
    stay_days: int
    age: int
    gender: str
    diagnosis_code: str
    department: str
    urgent: bool


class Visit(NamedTuple):
    key: str
    arrival: dt.datetime
    end: dt.datetime
    encounter_type: str
    department: str
    age: int
    gender: str
    diagnosis_code: str
    urgent: bool
    stay_days: int
    real: bool                                       # copies a real admission


def diagnosis_group(code: str | None) -> str:
    """ICD-10 chapter of a code; ``other`` for the remaining chapters, ``unknown`` without a usable code."""
    head = (code or "").strip().upper()[:3]
    if len(head) < 3 or not head[0].isalpha() or not head[1:].isalnum():
        return "unknown"
    return next((name for first, last, name in CHAPTERS if first <= head <= last), "other")


class Templates:
    def __init__(self, rows: Iterable[Template]):
        import pyarrow as pa

        rows = list(rows)
        self._index(pa.table({name: [getattr(row, name) for row in rows] for name in Template._fields}))

    @classmethod
    def load(cls, path: str | Path, filesystem=None) -> "Templates":
        """Read the output of ``generators/real_admissions/prepare.py`` (a Parquet file or directory)."""
        import pyarrow.parquet as pq

        self = cls.__new__(cls)
        self._index(pq.read_table(path if filesystem else str(path), columns=list(Template._fields),
                                  filesystem=filesystem))
        return self

    def _index(self, table) -> None:
        # Kept as one sorted Arrow table: half a million Python tuples would need over 100 MB.
        self._table = table.select(list(Template._fields)).sort_by(
            [(name, "ascending") for name in Template._fields])
        days = self._table["admitted_on"].to_pylist()
        urgent = self._table["urgent"].to_pylist()
        self._span: dict[dt.date, tuple[int, int]] = {}
        for position, day in enumerate(days):
            start, _ = self._span.get(day, (position, 0))
            self._span[day] = (start, position + 1)
        if not days or days[-1] - days[0] < REPLAY - dt.timedelta(days=1):
            raise ValueError("the templates must cover at least 364 days")
        self.first_day, self.last_day = days[0], days[-1]
        urgent_rows, rows = sum(urgent), len(urgent)
        # Simulated visits per urgent and per planned admission, from the two published shares.
        self.emergency_per_urgent = 1 / EMERGENCY_ADMITTED - 1
        outpatient = rows * (1 / ADMISSION_SHARE - 1) - urgent_rows * self.emergency_per_urgent
        if rows == urgent_rows or outpatient < 0:
            raise ValueError("the templates need planned admissions as well as urgent ones")
        self.outpatient_per_planned = outpatient / (rows - urgent_rows)

    def rows(self) -> list[Template]:
        return [Template(**row) for row in self._table.to_pylist()]

    def source_day(self, day: dt.date) -> dt.date:
        """The day whose admissions are used for ``day``: itself, or the same weekday 52 weeks away."""
        while day > self.last_day:
            day -= REPLAY
        while day < self.first_day:
            day += REPLAY
        for step in (-REPLAY, REPLAY):
            other = day
            while self.first_day <= other <= self.last_day:
                if other in self._span:
                    return other
                other += step
        raise ValueError(f"no admissions for {day} or the same day of another year")

    def of_day(self, day: dt.date) -> list[Template]:
        start, stop = self._span[self.source_day(day)]
        return [Template(**row) for row in self._table.slice(start, stop - start).to_pylist()]


def _arrival(rng: random.Random, midnight: dt.datetime, column: int) -> dt.datetime:
    start, end = rng.choices([band[:2] for band in HOURS], [band[column] for band in HOURS])[0]
    return (midnight + dt.timedelta(hours=rng.uniform(start, end))).replace(microsecond=0)


def _discharge(rng: random.Random, arrival: dt.datetime, stay_days: int) -> dt.datetime:
    """On the real day of discharge, and at most 24 h x stay after the arrival.

    So a stay passes 72 hours exactly when the real one lasted more than 3 days.
    """
    midnight = arrival.replace(hour=0, minute=0, second=0)
    since_midnight = (arrival - midnight).total_seconds()
    if stay_days == 0:
        left = 86399 - since_midnight
        return arrival + dt.timedelta(seconds=int(rng.uniform(min(7200, left / 2), left)) or 1)
    earlier = rng.uniform(0, min(6 * 3600, since_midnight))
    return arrival + dt.timedelta(days=stay_days) - dt.timedelta(seconds=int(earlier))


def _copy(templates: Templates, day: dt.date, people: list[Template], seed: int, copy: int) -> list[Visit]:
    rng = random.Random(f"{seed}:{day}:{copy}")
    midnight = dt.datetime.combine(day, dt.time(), LOCAL)
    prefix = f"{day:%Y%m%d}-{copy}-"
    visits: list[Visit] = []

    def add(end, arrival, kind, department, person, urgent, stay, real):
        visits.append(Visit(f"{prefix}{len(visits) + 1:05d}", arrival.astimezone(dt.timezone.utc),
                            end.astimezone(dt.timezone.utc), kind, department, person.age, person.gender,
                            person.diagnosis_code, urgent, stay, real))

    for person in people:
        arrival = _arrival(rng, midnight, 3 if person.urgent else 2)
        add(_discharge(rng, arrival, person.stay_days), arrival, "icu" if person.department == "ICU" else "inpatient",
            person.department, person, person.urgent, person.stay_days, True)
    groups = ([p for p in people if p.urgent], [p for p in people if not p.urgent])
    for kind, group, ratio, column, hours in (
            ("emergency", groups[0], templates.emergency_per_urgent, 3, (2, 12)),
            ("outpatient", groups[1], templates.outpatient_per_planned, 2, (0.5, 3))):
        for _ in range(round(len(group) * ratio)):
            person = rng.choice(group)
            arrival = _arrival(rng, midnight, column)
            end = (arrival + dt.timedelta(hours=rng.uniform(*hours))).replace(microsecond=0)
            ward = "EMERGENCY" if kind == "emergency" else \
                "INTERNAL_MEDICINE" if person.department == "ICU" else person.department
            add(end, arrival, kind, ward, person, kind == "emergency", 0, False)
    return visits


def day_plan(templates: Templates, day: dt.date, seed: int, scale: int = 1) -> list[Visit]:
    """Every visit that arrives on one local day, in order of arrival.

    ``scale`` repeats the day for load tests; the first copy is always the plain day.
    """
    if type(scale) is not int or scale < 1:
        raise ValueError("scale must be a positive integer")
    people = templates.of_day(day)
    visits = [visit for copy in range(scale) for visit in _copy(templates, day, people, seed, copy)]
    return sorted(visits, key=lambda visit: (visit.arrival, visit.key))
