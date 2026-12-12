"""What the pages show, computed from rows of the stores (no connections here)."""
from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterable

PATIENCE = 120                     # seconds a fault may take from Kafka to ClickHouse before it counts as missed
_STAY = re.compile(r"RD[A-Z]{2}[0-9]{4}-[0-9]{1,9}(-fault[0-9]{1,9})?")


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
