"""Check a history built on real admissions before it replaces the tables in use.

Compares Silver with the prepared admissions it copies (admissions per month and ward, per weekday,
share of stays over 3 days per ward), and Gold with the calendar (no missing day). Prints one JSON
line and exits with 1 when something is off by more than ``--limit``.

    check_history.py --real-admissions s3a://.../admissions --history-start 2025-01-01 --history-end 2026-12-12
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import datetime as dt
import json

from generators.hospital_model import Templates

SETTLED_DAYS = 90      # stays that began later may still be open and are not compared
SMALL = 10      # groups may always differ by this many rows: raw data carries deliberate defects


def expected_admissions(templates, first: dt.date, last: dt.date, settled_days: int = SETTLED_DAYS) -> dict:
    month_ward, weekday, stays = Counter(), Counter(), defaultdict(Counter)
    for offset in range((last - first).days + 1):
        day = first + dt.timedelta(days=offset)
        for person in templates.of_day(day):
            month_ward[(f"{day:%Y-%m}", person.department)] += 1
            weekday[day.isoweekday()] += 1
            if day <= last - dt.timedelta(days=settled_days):
                stays[person.department][person.stay_days > 3] += 1
    return dict(month_ward=month_ward, weekday=weekday,
                stay_ward={ward: count[True] / sum(count.values()) for ward, count in stays.items()})


def compare(name: str, expected: dict, found: dict, *, limit: float, slack: float = SMALL) -> list[dict]:
    return [dict(check=name, key=key if isinstance(key, (str, int)) else "|".join(map(str, key)),
                 expected=expected.get(key, 0), found=found.get(key, 0))
            for key in sorted(expected.keys() | found.keys(), key=str)
            if abs(found.get(key, 0) - expected.get(key, 0)) > max(slack, limit * expected.get(key, 0))]


def check(spark, templates, first, last, limit) -> dict:
    from pyspark.sql import functions as F

    silver = spark.table("iceberg.silver.encounters").where("_source = 'batch'")
    local = F.from_utc_timestamp("admission_time", "Asia/Ho_Chi_Minh")
    admitted = (silver.where("encounter_type IN ('inpatient', 'icu')")
                .select("department", F.to_date(local).alias("day"), "length_of_stay_hours").cache())
    month_ward = {(r.month, r.department): r["count"] for r in admitted.groupBy(
        F.date_format("day", "yyyy-MM").alias("month"), "department").count().collect()}
    weekday = {r.w: r["count"] for r in admitted.groupBy(
        (F.weekday("day") + 1).alias("w")).count().collect()}
    closed = admitted.where(F.col("day") <= F.lit(last - dt.timedelta(days=SETTLED_DAYS)))
    stay = {r.department: r.share for r in closed.groupBy("department").agg(
        F.avg(F.coalesce((F.col("length_of_stay_hours") > 72).cast("double"), F.lit(1.0))).alias("share")).collect()}
    expected = expected_admissions(templates, first, last)
    problems = (compare("admissions per month and ward", expected["month_ward"], month_ward, limit=limit)
                + compare("admissions per weekday", expected["weekday"], weekday, limit=limit)
                + compare("share of stays over 3 days", expected["stay_ward"], stay, limit=limit, slack=0))
    days = {r.date for r in spark.table("iceberg.gold.department_daily_metrics").select("date").distinct().collect()}
    missing = [str(first + dt.timedelta(days=n)) for n in range((last - first).days + 1)
               if first + dt.timedelta(days=n) not in days]
    problems += [dict(check="day without a Gold row", key=day) for day in missing]
    use = {r.department: dict(mean=round(r.mean, 3), highest=round(r.highest, 3)) for r in
           spark.table("iceberg.gold.department_daily_metrics").where(F.col("date") >= F.lit(first + dt.timedelta(days=60)))
           .groupBy("department").agg(F.avg("bed_utilization").alias("mean"), F.max("bed_utilization").alias("highest")).collect()}
    types = {r.encounter_type: r["count"] for r in silver.groupBy("encounter_type").count().collect()}
    quarantine = {f"{r.entity}:{r.reason}": r["count"] for r in spark.table("iceberg.silver.quarantine").select(
        "entity", F.explode("reason_codes").alias("reason")).groupBy("entity", "reason").count().collect()}
    return dict(job="check_history", status="FAIL" if problems else "PASS", admissions=sum(month_ward.values()),
                expected_admissions=sum(expected["month_ward"].values()), visits=types, quarantine=quarantine,
                share_over_3_days={k: round(v, 4) for k, v in stay.items()}, bed_use=use,
                gold_days=len(days), problem_count=len(problems), problems=problems[:30])


def main(argv=None) -> int:
    from spark.common.iceberg import create_spark_session

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--real-admissions", required=True)
    parser.add_argument("--history-start", type=dt.date.fromisoformat, default=dt.date(2025, 1, 1))
    parser.add_argument("--history-end", type=dt.date.fromisoformat, required=True)
    parser.add_argument("--limit", type=float, default=0.05)
    args = parser.parse_args(argv)
    spark = create_spark_session("HospitalCheckHistory")
    try:
        report = check(spark, Templates.load_uri(args.real_admissions), args.history_start, args.history_end, args.limit)
    finally:
        spark.stop()
    print(json.dumps(report), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
