"""Real hospital admissions as templates for the simulated hospital.

Source: SIH/SUS, the admissions paid by Brazil's public health system, published by DATASUS
(ftp.datasus.gov.br, "RD" files: one per state and billing month). Nothing is stored on a
teammate's computer: a Spark job downloads the files inside the cluster, and only the prepared
rows reach MinIO.

Privacy: the source is de-identified but carries birth dates, postcodes and claim numbers. They
are never read; age is kept in years and the diagnosis as its three-character ICD-10 code.

    spark-submit generators/real_admissions/prepare.py --first 2025-01 --last 2026-09 \
        --target s3a://warehouse/_reference/real_admissions
"""
from __future__ import annotations

import argparse
import datetime as dt
import ftplib
import json
import logging
import os
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from generators.real_admissions import dbc

LOG = logging.getLogger(__name__)
HOST = "ftp.datasus.gov.br"
FOLDER = "/dissemin/publicos/SIHSUS/200801_/Dados"
SOURCE_COLUMNS = ("CNES", "ESPEC", "IDENT", "SEXO", "COD_IDADE", "IDADE", "DT_INTER", "DT_SAIDA", "DIAG_PRINC",
                  "CAR_INT", "UTI_MES_TO")
OUTPUT_FIELDS = ("hospital", "admitted_on", "stay_days", "age", "gender", "diagnosis_code", "department", "urgent")
WARDS = ("ICU", "CARDIOLOGY", "SURGERY", "INTERNAL_MEDICINE")
SURGICAL, CLINICAL = "01", "03"
ADULT = 16
# An admission is billed in its own month or later; 99.5 % arrive within three months
# (measured on the January 2024 file).
BILLING_DELAY_MONTHS = 3


def months(first: str, last: str) -> list[str]:
    year, month = map(int, first.split("-"))
    result = []
    while f"{year}-{month:02d}" <= last:
        result.append(f"{year}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    if not result:
        raise ValueError("the first month must not be after the last")
    return result


def last_complete_month(last_file: str) -> str:
    year, month = map(int, last_file.split("-"))
    index = year * 12 + month - 1 - BILLING_DELAY_MONTHS
    return f"{index // 12}-{index % 12 + 1:02d}"


def ward_of(specialty: str, diagnosis: str, icu_days: int) -> str:
    if icu_days > 0:
        return "ICU"
    if specialty == SURGICAL:
        return "SURGERY"
    return "CARDIOLOGY" if diagnosis.startswith("I") else "INTERNAL_MEDICINE"


def _day(text: str) -> dt.date | None:
    try:
        return dt.datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        return None


def admission(row: Mapping[str, str]) -> dict | None:
    """One usable adult admission, or None. Reads no birth date, postcode or claim number."""
    if row["IDENT"] != "1" or row["ESPEC"] not in (SURGICAL, CLINICAL):
        return None
    if row["COD_IDADE"] not in ("4", "5") or not row["IDADE"].isdigit():
        return None
    age = int(row["IDADE"]) + (100 if row["COD_IDADE"] == "5" else 0)
    gender = {"1": "M", "3": "F"}.get(row["SEXO"])
    admitted, left = _day(row["DT_INTER"]), _day(row["DT_SAIDA"])
    diagnosis = row["DIAG_PRINC"][:3]
    if age < ADULT or gender is None or len(diagnosis) < 3 or admitted is None or left is None or left < admitted:
        return None
    return dict(hospital=row["CNES"], admitted_on=admitted, stay_days=(left - admitted).days, age=age, gender=gender,
                diagnosis_code=diagnosis,
                department=ward_of(row["ESPEC"], diagnosis, int(row["UTI_MES_TO"] or 0)),
                urgent=row["CAR_INT"] != "01")


def choose_hospitals(counts: Mapping[str, Mapping[str, int]], *, days: int, per_day: float) -> list[str]:
    """The largest general hospitals that together reach the wanted admissions per day.

    General: every ward of the model holds at least 1 % of the hospital's admissions.
    """
    general = {name: sum(wards.values()) for name, wards in counts.items()
               if all(wards.get(ward, 0) >= 0.01 * sum(wards.values()) for ward in WARDS)}
    chosen, total = [], 0
    for name in sorted(general, key=lambda key: (-general[key], key)):
        if total >= days * per_day:
            break
        chosen.append(name)
        total += general[name]
    if total < days * per_day:
        raise ValueError(f"the general hospitals reach only {total / days:.0f} admissions a day, not {per_day:.0f}")
    return chosen


def download(name: str, target: Path, attempts: int = 6, folder: str = FOLDER) -> int:
    """Fetch one file; a broken transfer continues where it stopped."""
    for attempt in range(1, attempts + 1):
        try:
            with ftplib.FTP(HOST, timeout=60) as ftp:
                ftp.login()
                ftp.cwd(folder)
                ftp.voidcmd("TYPE I")
                size = ftp.size(name)
                have = target.stat().st_size if target.exists() else 0
                if have < size:
                    with target.open("ab") as handle:
                        ftp.retrbinary(f"RETR {name}", handle.write, rest=have or None)
                if target.stat().st_size == size:
                    return size
                raise OSError(f"{name}: {target.stat().st_size} of {size} bytes")
        except (OSError, EOFError, ftplib.Error) as error:
            if attempt == attempts:
                raise
            LOG.warning("file=%s attempt=%d error=%s", name, attempt, error)
            time.sleep(10 * attempt)
    raise AssertionError("unreachable")


def admissions_of(state: str, month: str) -> Iterator[dict]:
    name = f"RD{state}{month[2:4]}{month[5:7]}.dbc"
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="sih-") as folder:
        path = Path(folder) / name
        size = download(name, path)
        data = path.read_bytes()
    fetched = time.monotonic()
    read = kept = 0
    for values in dbc.records(data, SOURCE_COLUMNS):
        read += 1
        row = admission(dict(zip(SOURCE_COLUMNS, values)))
        if row:
            kept += 1
            yield row
    LOG.info("file=%s bytes=%d rows=%d kept=%d download_seconds=%.0f read_seconds=%.0f",
             name, size, read, kept, fetched - started, time.monotonic() - fetched)


def _write_month(state: str, month: str, target: str) -> tuple[str, int]:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyarrow import fs

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    scheme, _, host = endpoint.partition("://")
    store = fs.S3FileSystem(access_key=os.environ["MINIO_ACCESS_KEY"], secret_key=os.environ["MINIO_SECRET_KEY"],
                            endpoint_override=host, scheme=scheme or "http",
                            region=os.environ.get("MINIO_REGION", "us-east-1"))
    path = f"{target.split('://', 1)[1].rstrip('/')}/by_file/{state}-{month}.parquet"
    if store.get_file_info(path).type == fs.FileType.File:       # a rerun continues after the files already done
        return month, pq.read_metadata(path, filesystem=store).num_rows
    schema = pa.schema([("hospital", pa.string()), ("admitted_on", pa.date32()), ("stay_days", pa.int32()),
                        ("age", pa.int32()), ("gender", pa.string()), ("diagnosis_code", pa.string()),
                        ("department", pa.string()), ("urgent", pa.bool_())])
    table = pa.Table.from_pylist(list(admissions_of(state, month)), schema=schema)
    pq.write_table(table, path, filesystem=store, compression="zstd")
    return month, table.num_rows


def prepare(spark, *, state: str, first: str, last: str, target: str, per_day: float) -> dict:
    from pyspark.sql import functions as F

    files = months(first, last)
    done = dict(spark.sparkContext.parallelize(files, len(files))
                .map(lambda month: _write_month(state, month, target)).collect())
    complete = last_complete_month(last)
    start = dt.date.fromisoformat(f"{first}-01")
    year, month = map(int, complete.split("-"))
    stop = dt.date(year + month // 12, month % 12 + 1, 1)
    rows = (spark.read.parquet(*[f"{target.rstrip('/')}/by_file/{state}-{name}.parquet" for name in files])
            .where((F.col("admitted_on") >= F.lit(start)) & (F.col("admitted_on") < F.lit(stop))).cache())
    counts: dict[str, dict[str, int]] = {}
    for row in rows.groupBy("hospital", "department").count().collect():
        counts.setdefault(row["hospital"], {})[row["department"]] = row["count"]
    chosen = choose_hospitals(counts, days=(stop - start).days, per_day=per_day)
    selected = rows.where(F.col("hospital").isin(chosen))
    (selected.orderBy("admitted_on", "hospital", "department", "diagnosis_code", "age", "stay_days")
     .coalesce(1).write.mode("overwrite").option("compression", "zstd")
     .parquet(f"{target.rstrip('/')}/admissions"))
    total = selected.count()
    by_ward = {row["department"]: dict(rows=row["n"], mean_stay=round(row["stay"], 2), over_3_days=round(row["long"], 3))
               for row in selected.groupBy("department").agg(
                   F.count("*").alias("n"), F.avg("stay_days").alias("stay"),
                   F.avg((F.col("stay_days") > 3).cast("double")).alias("long")).collect()}
    return dict(job="real_admissions", files=len(done), file_rows=sum(done.values()), first_day=str(start),
                last_day=str(stop - dt.timedelta(days=1)), hospitals=len(chosen), admissions=total,
                per_day=round(total / (stop - start).days, 1), departments=by_ward)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--state", default="SP")
    parser.add_argument("--first", default="2025-01", help="first billing month and first month of admissions")
    parser.add_argument("--last", default="2026-09", help="last billing month published")
    parser.add_argument("--per-day", type=float, default=720, help="admissions a day the chosen hospitals must reach")
    parser.add_argument("--target", default="s3a://warehouse/_reference/real_admissions")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from spark.common.iceberg import create_spark_session

    spark = create_spark_session("real-admissions")
    try:
        started = time.monotonic()
        summary = prepare(spark, state=args.state, first=args.first, last=args.last, target=args.target,
                          per_day=args.per_day)
        print(json.dumps(dict(summary, seconds=round(time.monotonic() - started, 1))), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
