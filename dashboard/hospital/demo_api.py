"""Back end of the website's Demo page (dashboard/hospital/static/demo.html).

Everything here goes through the real platform:
- batch example: generated rows are INSERTed into the Bronze Iceberg tables through
  Trino under a fresh batch ID, then checked with the Silver quality rules in SQL;
- storage: file counts and bytes of every Iceberg table (MinIO) and ClickHouse table;
- SQL console: read-only queries against Trino or ClickHouse;
- metrics: fixed Prometheus queries used by the Grafana monitoring dashboard;
- flush: pauses the event generator and discharges every open manual stay, so the
  live census drains through Kafka -> Spark -> ClickHouse like any other event.
Kafka and Bronze are append-only, so a flush never deletes history.
"""
from __future__ import annotations

from datetime import datetime, timezone
import base64
import json
import os
import random
import re
import time
import urllib.parse
import urllib.request
import uuid

from spark.common.trino import query as trino_rows

MAX_ROWS = 200
IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
READ_ONLY = re.compile(r"^\s*(select|with|show|describe|explain)\b", re.I)
BRONZE = ("patients", "encounters", "lab_results", "medications", "vitals", "bed_events")
METRICS = {
    "kafka_lag": "sum(hospital_kafka_lag)",
    "rows_per_second": "sum(hospital_stream_processed_rows_per_second)",
    "batch_seconds": "max(hospital_stream_batch_duration_seconds)",
    "duplicates": "sum(hospital_stream_batch_duplicate_events)",
    "late_events": "sum(hospital_stream_batch_late_events)",
    "stream_up": 'max(up{job="hospital-stream"} * hospital_stream_active)',
}


# --- SQL console ---------------------------------------------------------------

def check_read_only(sql: str) -> str:
    if not isinstance(sql, str):
        raise ValueError("SQL must be text.")
    text = sql.strip().rstrip(";").strip()
    if not text or len(text) > 4000:
        raise ValueError("SQL must be 1–4000 characters.")
    if ";" in text:
        raise ValueError("Only one statement is allowed.")
    if not READ_ONLY.match(text):
        raise ValueError("Only SELECT, WITH, SHOW, DESCRIBE or EXPLAIN are allowed.")
    # Trino has no read-only session flag, so statements that write anything (including
    # ANALYZE statistics and WITH SESSION overrides) are refused by keyword.
    if re.search(r"\b(insert|update|delete|merge|drop|alter|create|truncate|grant|revoke|deny|call|set|reset|optimize|kill|"
                 r"attach|detach|rename|analyze|refresh|comment|execute|prepare|deallocate|use|start|commit|rollback|session)\b",
                 re.sub(r"'(?:[^']|'')*'", "''", text), re.I):
        raise ValueError("The console is read-only.")
    return text


def trino_table(url: str, sql: str, timeout: float = 25) -> dict:
    """Like spark.common.trino.query, but also returns column names; stops at MAX_ROWS."""
    base = url.rstrip("/")
    deadline = time.monotonic() + timeout
    request = urllib.request.Request(base + "/v1/statement", data=sql.encode(), headers={
        "X-Trino-User": "hospital-demo-console", "Content-Type": "text/plain; charset=utf-8"})
    headers = {"X-Trino-User": "hospital-demo-console", "X-Trino-Session": f"query_max_execution_time={int(timeout)}s"}
    request.add_header("X-Trino-Session", headers["X-Trino-Session"])
    columns, rows, current = None, [], None

    def cancel():
        if current:
            try:
                urllib.request.urlopen(urllib.request.Request(current, method="DELETE", headers=headers), timeout=5)
            except OSError:
                pass

    while True:
        if time.monotonic() > deadline:
            cancel()
            raise TimeoutError("The query took longer than 25 seconds.")
        try:
            with urllib.request.urlopen(request, timeout=min(30, max(deadline - time.monotonic(), 1))) as response:
                result = json.load(response)
        except TimeoutError:
            cancel()
            raise
        if result.get("error"):
            raise ValueError("Trino: " + result["error"].get("message", "query failed")[:400])
        columns = columns or [c["name"] for c in result.get("columns", [])] or None
        rows.extend(result.get("data", []))
        nxt = result.get("nextUri")
        if not nxt or len(rows) >= MAX_ROWS:
            if nxt:  # stop the rest
                current = nxt
                cancel()
            return dict(columns=columns or [], rows=rows[:MAX_ROWS], truncated=len(rows) > MAX_ROWS or bool(nxt))
        if urllib.parse.urlsplit(nxt).netloc != urllib.parse.urlsplit(base).netloc:
            raise ValueError("unexpected Trino continuation host")
        current = nxt
        request = urllib.request.Request(nxt, headers=headers)


CLICKHOUSE_BLOCKED = re.compile(
    r"\b(settings|format|into)\b|\b(url|file|s3|s3cluster|gcs|azureblobstorage|hdfs|remote|remotesecure|cluster|"
    r"clusterallreplicas|mysql|postgresql|mongodb|redis|sqlite|jdbc|odbc|executable|input|dictionary|"
    r"deltalake|iceberg|hudi|view|merge)\s*\(", re.I)


def clickhouse_table(clickhouse, sql: str) -> dict:
    """Run sql as the API's ClickHouse user (a readonly=1 account) and read at most
    MAX_ROWS + 1 rows from the streamed response, so a large result never reaches memory.
    The query may not carry SETTINGS/FORMAT (it could lift the time limit) or call
    external table functions."""
    if CLICKHOUSE_BLOCKED.search(re.sub(r"'(?:[^'\\]|\\.|'')*'", "''", sql)):
        raise ValueError("SETTINGS, FORMAT and external table functions are not allowed in the console.")
    auth = base64.b64encode(f"{clickhouse.user}:{clickhouse.password}".encode()).decode()
    # The newline keeps a trailing "--" comment in sql from swallowing the FORMAT clause.
    url = clickhouse.url + "/?" + urllib.parse.urlencode(
        {"query": f"{sql}\nFORMAT JSONCompactEachRowWithNamesAndTypes", "max_execution_time": 20})
    lines = []
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=b"", headers={"Authorization": "Basic " + auth}),
                                    timeout=25) as response:
            for line in response:
                lines.append(json.loads(line))
                if len(lines) >= MAX_ROWS + 3:  # names + types + MAX_ROWS + 1
                    break
    except urllib.error.HTTPError as exc:
        raise ValueError("ClickHouse: " + exc.read().decode("utf-8", "replace")[:400]) from None
    if len(lines) < 2:
        return dict(columns=[], rows=[], truncated=False)
    rows = lines[2:]
    if rows and isinstance(rows[-1], dict) and "exception" in rows[-1]:
        raise ValueError("ClickHouse: " + str(rows[-1]["exception"])[:400])
    return dict(columns=lines[0], rows=rows[:MAX_ROWS], truncated=len(rows) > MAX_ROWS)


def run_sql(app, body: dict) -> dict:
    if not isinstance(body, dict) or set(body) != {"engine", "sql"}:
        raise ValueError("Send engine and sql.")
    sql = check_read_only(body["sql"])
    started = time.monotonic()
    if body["engine"] == "trino":
        result = trino_table(app.trino, sql)
    elif body["engine"] == "clickhouse":
        try:
            result = clickhouse_table(app.clickhouse, sql)
        except RuntimeError as exc:
            raise ValueError(str(exc)[:400]) from None
    else:
        raise ValueError("engine must be trino or clickhouse.")
    return dict(result, engine=body["engine"], seconds=round(time.monotonic() - started, 2))


# --- Storage -------------------------------------------------------------------

def storage(app) -> dict:
    tables = trino_rows(app.trino, "SELECT table_schema, table_name FROM iceberg.information_schema.tables "
                        "WHERE table_schema IN ('bronze','silver','gold') AND table_type='BASE TABLE' "
                        "ORDER BY 1, 2", timeout=25)
    iceberg = []
    for s, t in tables:
        if not (IDENT.match(s) and IDENT.match(t)):
            continue
        try:
            row = trino_rows(app.trino, f"SELECT count(*), coalesce(sum(file_size_in_bytes),0), coalesce(sum(record_count),0) "
                             f"FROM iceberg.{s}.\"{t}$files\"", timeout=30)[0]
        except RuntimeError as exc:
            if "snapshot()" not in str(exc):  # a table with no commit yet has no snapshot
                raise
            row = [0, 0, 0]
        iceberg.append((s, t, *row))
    iceberg = [dict(layer=s, table=t, files=f, bytes=b, rows=r) for s, t, f, b, r in iceberg]
    try:
        serving = [dict(table=r["name"], rows=int(r["total_rows"] or 0), bytes=int(r["total_bytes"] or 0))
                   for r in app.clickhouse.rows("SELECT name, total_rows, total_bytes FROM system.tables "
                                                "WHERE database='hospital' AND engine NOT LIKE '%View%' ORDER BY name")]
    except Exception:  # noqa: BLE001 - serving is optional on this page; Iceberg is the source of truth
        serving = None
    return dict(iceberg=iceberg, clickhouse=serving, total_bytes=sum(t["bytes"] for t in iceberg),
                measured_at=datetime.now(timezone.utc).isoformat())


def preview(app, name: str) -> dict:
    match = re.fullmatch(r"(bronze|silver|gold)\.([a-z_][a-z0-9_]*)", name or "")
    if not match:
        raise ValueError("Pick a table such as silver.encounters.")
    return trino_table(app.trino, f"SELECT * FROM iceberg.{match[1]}.{match[2]} LIMIT 20")


# --- Batch example -------------------------------------------------------------

def _literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return "nan()" if value != value else repr(value)
    if isinstance(value, datetime):
        value = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S.%f')} UTC'"
    return "'" + str(value).replace("'", "''") + "'"


def example_batch(patients: int = 15, now=None, seed_slot=None) -> tuple[str, dict]:
    """Generate a small dirty batch. Patient numbers start at 90,000,000 and encounter/lab
    IDs carry a 7-digit prefix, so they never meet the regular batches; a random slot keeps
    two demo batches apart (1 in 450,000 chance of reuse)."""
    from generators.batch_generator.generate import DEFAULT_CONFIG, GeneratorConfig, generate_tables

    now = now or time.time()
    slot = random.SystemRandom().randrange(450_000) if seed_slot is None else seed_slot
    cfg = GeneratorConfig.from_yaml(DEFAULT_CONFIG, patients=patients, seed=slot, patient_offset=90_000_000 + slot * 20,
                                    id_prefix="9" + f"{slot:06d}")
    tables, _ = generate_tables(cfg)
    return f"web-demo-{int(now)}-{slot:06d}", {name: table.to_pylist() for name, table in tables.items()}


def load_batch(app) -> dict:
    batch_id, data = example_batch()
    started = time.monotonic()
    written = {}
    for entity in BRONZE:
        rows = data[entity]
        columns = [r[0] for r in trino_rows(app.trino, "SELECT column_name FROM iceberg.information_schema.columns "
                                            f"WHERE table_schema='bronze' AND table_name='{entity}_raw' ORDER BY ordinal_position")]
        if not columns:
            raise ValueError(f"bronze.{entity}_raw does not exist yet; run the batch bootstrap first.")
        meta = {"_source": "'web-demo'", "_ingested_at": "current_timestamp", "_batch_id": _literal(batch_id),
                "_schema_version": "1"}
        values = []
        for row in rows:
            cells = []
            for column in columns:
                if column == "_event_id":
                    cells.append(_literal(row.get("event_id")))
                elif column in meta:
                    cells.append(meta[column])
                else:
                    cells.append(_literal(row.get(column)))
            values.append("(" + ", ".join(cells) + ")")
        for i in range(0, len(values), 400):
            trino_rows(app.trino, f"INSERT INTO iceberg.bronze.{entity}_raw ({', '.join(columns)}) VALUES "
                       + ", ".join(values[i:i + 400]), timeout=120)
        written[entity] = len(rows)
    b = _literal(batch_id)
    checks = trino_rows(app.trino, f"""
        SELECT 'DUPLICATE_ENCOUNTER', count(*) - count(DISTINCT encounter_id) FROM iceberg.bronze.encounters_raw WHERE _batch_id={b}
        UNION ALL SELECT 'DISCHARGE_BEFORE_ADMISSION', count_if(discharge_time < admission_time) FROM iceberg.bronze.encounters_raw WHERE _batch_id={b}
        UNION ALL SELECT 'NON_CANONICAL_DEPARTMENT', count_if(department NOT IN ('EMERGENCY','ICU','CARDIOLOGY','INTERNAL_MEDICINE','SURGERY')) FROM iceberg.bronze.encounters_raw WHERE _batch_id={b}
        UNION ALL SELECT 'DUPLICATE_LAB_RESULT', count(*) - count(DISTINCT lab_result_id) FROM iceberg.bronze.lab_results_raw WHERE _batch_id={b}""",
                        timeout=60)
    sample = trino_table(app.trino, "SELECT patient_id, full_name, national_id, gender, birth_year, city "
                         f"FROM iceberg.bronze.patients_raw WHERE _batch_id={b} ORDER BY patient_id LIMIT 5")
    return dict(batch_id=batch_id, rows=written, total_rows=sum(written.values()),
                quality=[dict(rule=r, rows=n) for r, n in checks], sample=sample,
                seconds=round(time.monotonic() - started, 2))


# --- Stream flush ----------------------------------------------------------------

def flush(app) -> dict:
    from generators.stream_generator import manual_visits

    app.daily.set_enabled(False)
    discharged = 0
    for stay in manual_visits.listing(app.daily)["items"]:
        if stay.get("bed_id"):
            manual_visits.submit(app.daily, dict(request_id=str(uuid.uuid4()), action="discharge",
                                                 encounter_id=stay["encounter_id"], revision=stay["revision"]))
            discharged += 1
    return dict(generator_enabled=False, discharged_manual_stays=discharged,
                flushed_at=datetime.now(timezone.utc).isoformat())


# --- Prometheus --------------------------------------------------------------------

def metrics(app, minutes: int = 30) -> dict:
    base = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090").rstrip("/")
    end = time.time()
    series = {}
    for key, expr in METRICS.items():
        params = urllib.parse.urlencode(dict(query=expr, start=end - minutes * 60, end=end, step=60))
        try:
            with urllib.request.urlopen(f"{base}/api/v1/query_range?{params}", timeout=10) as response:
                result = json.load(response)["data"]["result"]
            series[key] = [[int(t), float(v)] for t, v in result[0]["values"]] if result else []
        except (OSError, ValueError, KeyError):
            series[key] = None
    return dict(series=series, queries=METRICS, minutes=minutes, prometheus=bool(any(v is not None for v in series.values())))
