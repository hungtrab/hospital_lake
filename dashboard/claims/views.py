"""What the pages show, computed from rows of the stores (no connections here)."""
from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Iterable

PATIENCE = 120                     # seconds a fault may take from Kafka to ClickHouse before it counts as missed
_STAY = re.compile(r"RD[A-Z]{2}[0-9]{4}-[0-9]{1,9}(-fault[0-9]{1,9})?")


# The Iceberg tables of this system, in the order the data passes them. MongoDB and ClickHouse have one each.
TABLES = ("bronze.claims_raw", "bronze.stay_events_raw", "silver.stays", "silver.stays_rejected", "silver.stay_events",
          "silver.stay_events_rejected", "gold.stays_daily", "gold.stays_monthly", "gold.stays_by_diagnosis",
          "gold.stays_by_procedure", "gold.stays_by_hospital", "gold.claims_quality", "gold.code_names")

# The columns that show best what cleaning does to a stay.
TRACE_SOURCE = ("ESPEC", "SEXO", "COD_IDADE", "IDADE", "DT_INTER", "DT_SAIDA", "DIAG_PRINC", "MORTE")
TRACE_NAMES = ("stay_id", "specialty", "sex", "age", "admitted_on", "discharged_on", "stay_days", "diagnosis", "died")
TRACE_SILVER = ("stay_id, specialty, sex, age, CAST(admitted_on AS varchar), CAST(discharged_on AS varchar), stay_days, "
                "diagnosis, died")


def source_row(stay: str) -> tuple[str, int]:
    """The published file and row a stay of the batch came from."""
    file, row = stay_id(stay).split("-")
    return file + ".dbc", int(row)


def stay_id(text: str) -> str:
    text = (text or "").strip()
    if not _STAY.fullmatch(text):
        raise ValueError("Mã ca không hợp lệ. Ví dụ: RDSP2604-123456")
    return text


def compare_faults(faults: Iterable[dict], stream: Iterable[dict], now: float) -> dict:
    """What was sent broken against what the stream decided, per event and per kind."""
    decided = {(row["kafka_partition"], row["kafka_offset"]): row for row in stream}
    result, kinds = [], {}
    for fault in faults:
        row = decided.get((fault["partition"], fault["offset"]))
        if row is None:
            state = "WAITING" if now - fault["sent_at"] <= PATIENCE else "MISSED"
        elif fault["expected"] in ("DUPLICATE", "LATE"):
            state = "CAUGHT" if row["outcome"] == fault["expected"] else "MISSED"
        else:
            state = "CAUGHT" if row["outcome"] == "REJECTED" and fault["expected"] in row["reasons"] else "MISSED"
        result.append(dict(fault, result=state, outcome=row and row["outcome"], reasons=row["reasons"] if row else []))
        kind = kinds.setdefault(fault["kind"], dict(kind=fault["kind"], sent=0, caught=0, waiting=0, missed=0))
        kind["sent"] += 1
        kind[state.lower()] += 1
    totals = {name: sum(kind[name] for kind in kinds.values()) for name in ("sent", "caught", "waiting", "missed")}
    return dict(faults=result, kinds=list(kinds.values()), **totals)


def in_hospital(baseline: Iterable[dict], moves: Iterable[dict]) -> dict[str, int]:
    """People in hospital per specialty: the end of history plus what the stream counted since."""
    result = {row["specialty"]: int(row["in_hospital"]) for row in baseline}
    for row in moves:
        sign = 1 if row["event_type"] == "ADMISSION" else -1
        result[row["specialty"]] = result.get(row["specialty"], 0) + sign * int(row["events"])
    return result


def batch_state(rows: Iterable[dict]) -> dict:
    """The newest days of gold.stays_daily: last day, people in hospital then, and how far batch read the stream."""
    rows, days, sums = list(rows), {}, ("admissions", "discharges", "deaths", "in_hospital")
    for row in rows:
        total = days.setdefault(row["day"], dict.fromkeys(sums, 0))
        for name in sums:
            total[name] += int(row[name])
    last = max(days)
    newest = [row for row in rows if row["day"] == last]
    return dict(day=last, offsets=json.loads(newest[0]["offsets"] or "null"),
                in_hospital=[dict(specialty=row["specialty"], in_hospital=int(row["in_hospital"])) for row in newest],
                days=[dict(day=name, **days[name]) for name in sorted(days)])


def not_folded(day: str, offsets: dict | None) -> str:
    """ClickHouse condition: the events batch has not counted. A late event of a folded day lies behind the offsets."""
    if not offsets:
        return "1"
    read = " OR ".join(f"(kafka_partition = {int(p)} AND kafka_offset <= {int(o)})" for p, o in sorted(offsets.items()))
    return f"(event_day > '{dt.date.fromisoformat(day)}' OR NOT ({read}))"


def joined_days(history: Iterable[dict], stream: Iterable[dict]) -> list[dict]:
    """One row per day, from batch and then from the stream. A late event also corrects the batch day it belongs to."""
    result, late, moved = [], {row["day"]: row for row in stream}, 0
    history = list(history)
    for day in sorted(set(late) - {row["day"] for row in history}):
        if day < history[0]["day"]:                                  # before the days shown: only the level changes
            row = late.pop(day)
            moved += row["admissions"] - row["discharges"]
    for row in history:
        more = late.pop(row["day"], None)
        if more:
            moved += more["admissions"] - more["discharges"]
            row = dict(row, **{name: row[name] + more[name] for name in ("admissions", "discharges", "deaths")})
        result.append(dict(row, in_hospital=row["in_hospital"] + moved, live=False))
    inside = result[-1]["in_hospital"]
    for day in sorted(late):
        inside += late[day]["admissions"] - late[day]["discharges"]
        result.append(dict(late[day], in_hospital=inside, live=True))
    return result


def per_minute(rows: Iterable[dict], now: dt.datetime, minutes: int = 20) -> list[dict]:
    """The last whole minutes, oldest first, with a zero where nothing arrived."""
    found = {row["minute"][:16]: row for row in rows}
    end = now.replace(second=0, microsecond=0)
    result = []
    for back in range(minutes, 0, -1):
        minute = (end - dt.timedelta(minutes=back)).strftime("%Y-%m-%d %H:%M")
        row = found.get(minute, {})
        result.append(dict(minute=minute + ":00Z", events=int(row.get("events", 0)), faults=int(row.get("faults", 0))))
    return result
