"""Land the hospital records of one Brazilian state as published, for the Bronze layer.

Source: SIH/SUS "RD" files of DATASUS (one per state and billing month), one row per hospital stay paid
by the public health system. Every value stays the text of the source; typing, decoding and rejecting
bad rows belong to Silver. Nothing is added except the file name and the row number.

Personal and claim columns (birth date, postcode, home town, skin colour, claim and tax numbers) are
never read. Nothing is stored on a teammate's computer: executors download the files in the cluster.

    spark-submit generators/real_admissions/land.py --first 2025-01 --last 2026-09 \
        --target s3a://warehouse/claims/_landing/rd
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import tempfile
import time
from itertools import islice
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from generators.real_admissions import dbc
from generators.real_admissions.prepare import download, months

COLUMNS = ("ANO_CMPT", "MES_CMPT", "CNES", "MUNIC_MOV", "NAT_JUR", "COMPLEX", "ESPEC", "IDENT", "CAR_INT",
           "SEXO", "COD_IDADE", "IDADE", "DT_INTER", "DT_SAIDA", "DIAS_PERM", "DIAG_PRINC",
           *(f"DIAGSEC{n}" for n in range(1, 10)), "PROC_SOLIC", "PROC_REA", "UTI_MES_TO", "MARCA_UTI",
           "VAL_TOT", "VAL_UTI", "COBRANCA", "MORTE")


def file_name(state: str, month: str) -> str:
    return f"RD{state}{month[2:4]}{month[5:7]}.dbc"


def fetch(state: str, month: str) -> bytes:
    with tempfile.TemporaryDirectory(prefix="sih-") as folder:
        path = Path(folder) / file_name(state, month)
        download(path.name, path)
        return path.read_bytes()


def write_month(state: str, month: str, path: str, filesystem=None, batch: int = 50_000) -> int:
    """One source file as one Parquet file of text columns; returns the number of rows."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([(name, pa.string()) for name in COLUMNS]
                       + [("_source_file", pa.string()), ("_source_row", pa.int64())])
    rows, written = dbc.records(fetch(state, month), COLUMNS), 0
    with pq.ParquetWriter(path, schema, filesystem=filesystem, compression="zstd") as writer:
        while part := list(islice(rows, batch)):
            numbers = range(written + 1, written + len(part) + 1)
            writer.write_table(pa.table([*(pa.array(column, pa.string()) for column in zip(*part)),
                                         pa.array([file_name(state, month)] * len(part), pa.string()),
                                         pa.array(numbers, pa.int64())], schema=schema))
            written += len(part)
    return written


def _land(state: str, month: str, target: str) -> tuple[str, int]:
    import pyarrow.parquet as pq
    from pyarrow import fs

    from generators.hospital_model import object_store

    store = object_store()
    path = f"{target.split('://', 1)[1].rstrip('/')}/{state}-{month}.parquet"
    if store.get_file_info(path).type == fs.FileType.File:     # a rerun continues after the finished files
        return month, pq.read_metadata(path, filesystem=store).num_rows
    return month, write_month(state, month, path, store)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--state", default="SP")
    parser.add_argument("--first", default="2025-01", help="first billing month")
    parser.add_argument("--last", default="2026-09", help="last billing month published")
    parser.add_argument("--target", default="s3a://warehouse/claims/_landing/rd")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from spark.common.iceberg import create_spark_session

    files = months(args.first, args.last)
    spark = create_spark_session("land-claims")
    try:
        started = time.monotonic()
        rows = dict(spark.sparkContext.parallelize(files, len(files))
                    .map(lambda month: _land(args.state, month, args.target)).collect())
        print(json.dumps(dict(job="land_claims", files=len(rows), rows=sum(rows.values()), rows_per_file=rows,
                              seconds=round(time.monotonic() - started, 1))), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
