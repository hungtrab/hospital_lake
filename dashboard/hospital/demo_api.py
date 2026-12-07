"""Back end of the Manual entry, Batch import, Streaming and SQL pages (dashboard/hospital/static/demo.js).

Everything here goes through the real platform:
- batch example: generated rows are INSERTed into the Bronze Iceberg tables through
  Trino under a fresh batch ID, then checked with the Silver quality rules in SQL;
- storage: file counts and bytes of every Iceberg table (MinIO) and ClickHouse table;
- SQL console: read-only queries against Trino or ClickHouse, and read-only aggregation
  pipelines against the MongoDB event store;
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
MAX_BYTES = 8_000_000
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
    """Shape check only: one statement that starts like a query. The real guarantees are in
    the engines: Trino's access control makes the console user read-only and forbids session
    properties (infra/docker/trino/rules.json); the ClickHouse user is readonly=1 with
    max_execution_time capped at 60 s (infra/docker/clickhouse/bootstrap.sh)."""
    if not isinstance(sql, str):
        raise ValueError("SQL must be text.")
    text = sql.strip().rstrip(";").strip()
    if not text or len(text) > 4000:
        raise ValueError("SQL must be 1–4000 characters.")
    if ";" in text:
        raise ValueError("Only one statement is allowed.")
    if not READ_ONLY.match(text):
        raise ValueError("Only SELECT, WITH, SHOW, DESCRIBE or EXPLAIN are allowed.")
    return text


def _read_capped(response, budget: list) -> bytes:
    """Read one response body, charging it to budget[0]; refuse results that are too large."""
    body = response.read(budget[0] + 1)
    budget[0] -= len(body)
    if budget[0] < 0:
        raise ValueError(f"The result is larger than {MAX_BYTES // 1_000_000} MB; select fewer or narrower columns.")
    return body


def trino_table(url: str, sql: str, timeout: float = 25) -> dict:
    """Run sql as hospital-demo-console; stop at MAX_ROWS rows or MAX_BYTES bytes and cancel
    the query on Trino when stopping early or on timeout."""
    base = url.rstrip("/")
    deadline = time.monotonic() + timeout
    headers = {"X-Trino-User": "hospital-demo-console"}
    request = urllib.request.Request(base + "/v1/statement", data=sql.encode(),
                                     headers={**headers, "Content-Type": "text/plain; charset=utf-8"})
    columns, rows, current, budget = None, [], None, [MAX_BYTES]

    def cancel():
        if current:
            try:
                urllib.request.urlopen(urllib.request.Request(current, method="DELETE", headers=headers), timeout=5)
            except OSError:
                pass

    try:
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError("The query took longer than 25 seconds.")
            with urllib.request.urlopen(request, timeout=min(30, max(deadline - time.monotonic(), 1))) as response:
                result = json.loads(_read_capped(response, budget))
            if result.get("error"):
                raise ValueError("Trino: " + result["error"].get("message", "query failed")[:400])
            columns = columns or [c["name"] for c in result.get("columns", [])] or None
            rows.extend(result.get("data", []))
            nxt = result.get("nextUri")
            if nxt and urllib.parse.urlsplit(nxt).netloc != urllib.parse.urlsplit(base).netloc:
                raise ValueError("unexpected Trino continuation host")
            current = nxt
            if not nxt or len(rows) >= MAX_ROWS:
                cancel()  # no-op when the query already finished
                return dict(columns=columns or [], rows=rows[:MAX_ROWS], truncated=len(rows) > MAX_ROWS or bool(nxt))
            request = urllib.request.Request(nxt, headers=headers)
    except (OSError, ValueError):  # TimeoutError and URLError are OSErrors
        cancel()
        raise


def clickhouse_table(clickhouse, sql: str) -> dict:
    """Run sql as the API's readonly ClickHouse user, streaming at most MAX_ROWS + 1 rows and
    MAX_BYTES bytes, so a large result never reaches the API's memory."""
    auth = base64.b64encode(f"{clickhouse.user}:{clickhouse.password}".encode()).decode()
    # The newline keeps a trailing "--" comment in sql from swallowing the FORMAT clause.
    url = clickhouse.url + "/?" + urllib.parse.urlencode(
        {"query": f"{sql}\nFORMAT JSONCompactEachRowWithNamesAndTypes", "max_execution_time": 20})
    lines, budget = [], MAX_BYTES
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=b"", headers={"Authorization": "Basic " + auth}),
                                    timeout=25) as response:
            while len(lines) < MAX_ROWS + 3:  # names + types + MAX_ROWS + 1
                line = response.readline(budget + 1)
                if not line:
                    break
                budget -= len(line)
                if budget < 0:
                    raise ValueError(f"The result is larger than {MAX_BYTES // 1_000_000} MB; "
                                     "select fewer or narrower columns.")
                if line.startswith(b"Code: ") or b"DB::Exception" in line[:200]:
                    raise ValueError("ClickHouse: " + line.decode("utf-8", "replace")[:400])
                lines.append(json.loads(line))
    except urllib.error.HTTPError as exc:
        raise ValueError("ClickHouse: " + exc.read(2000).decode("utf-8", "replace")[:400]) from None
    if len(lines) < 2:
        return dict(columns=[], rows=[], truncated=False)
    rows = lines[2:]
    return dict(columns=lines[0], rows=rows[:MAX_ROWS], truncated=len(rows) > MAX_ROWS)


MONGO_STAGES = {"$match", "$project", "$group", "$sort", "$limit", "$skip", "$count", "$unwind",
                "$addFields", "$set", "$unset", "$sortByCount", "$bucket", "$facet"}
MONGO_FORBIDDEN = {"$where", "$function", "$accumulator", "$out", "$merge", "$lookup", "$graphLookup", "$unionWith"}


def check_mongo_pipeline(text: str) -> list:
    """Shape check for the MongoDB console: a JSON pipeline (list of stages) or a filter
    (object, run as $match). The guarantee is the engine's: the API connects as
    hospital_reader, which has only the read role."""
    if not isinstance(text, str) or not text.strip() or len(text) > 4000:
        raise ValueError("The MongoDB query must be 1-4000 characters of JSON.")
    try:
        value = json.loads(text)
    except ValueError as exc:
        raise ValueError(f"MongoDB queries are JSON: {exc}") from None
    pipeline = [{"$match": value}] if isinstance(value, dict) else value
    if not isinstance(pipeline, list) or not pipeline or not all(isinstance(st, dict) and len(st) == 1 for st in pipeline):
        raise ValueError("Send a JSON list of stages, e.g. [{\"$match\": {...}}, {\"$group\": {...}}].")
    for stage in pipeline:
        name = next(iter(stage))
        if name not in MONGO_STAGES:
            raise ValueError(f"Stage {name} is not allowed; use " + ", ".join(sorted(MONGO_STAGES)) + ".")

    def visit(node):
        if isinstance(node, dict):
            for key, child in node.items():
                if key in MONGO_FORBIDDEN:
                    raise ValueError(f"{key} is not allowed.")
                visit(child)
        elif isinstance(node, list):
            for child in node:
                visit(child)
    visit(pipeline)
    return pipeline


def _plain(value):
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, (list, dict)):
        return json.loads(json.dumps(value, default=str))
    return str(value)


def mongo_table(collection, pipeline: list) -> dict:
    """Run a read-only pipeline on the events collection; at most MAX_ROWS rows, 20 s."""
    columns, rows = [], []
    for document in collection.aggregate(pipeline + [{"$limit": MAX_ROWS + 1}], maxTimeMS=20000):
        for key in document:
            if key not in columns:
                columns.append(key)
        rows.append(document)
    table = [[_plain(document.get(c)) for c in columns] for document in rows[:MAX_ROWS]]
    return dict(columns=columns, rows=table, truncated=len(rows) > MAX_ROWS)


def run_sql(app, body: dict) -> dict:
    if not isinstance(body, dict) or set(body) != {"engine", "sql"}:
        raise ValueError("Send engine and sql.")
    started = time.monotonic()
    if body["engine"] == "mongodb":
        events = app.mongo_events()
        if events is None:
            raise ValueError("MongoDB is not configured.")
        try:
            result = mongo_table(events, check_mongo_pipeline(body["sql"]))
        except ValueError:
            raise
        except Exception as exc:  # noqa: BLE001 - report engine errors (bad operator, timeout) to the user
            raise ValueError("MongoDB: " + str(exc)[:400]) from None
        return dict(result, engine="mongodb", seconds=round(time.monotonic() - started, 2))
    sql = check_read_only(body["sql"])
    if body["engine"] == "trino":
        result = trino_table(app.trino, sql)
    elif body["engine"] == "clickhouse":
        try:
            result = clickhouse_table(app.clickhouse, sql)
        except RuntimeError as exc:
            raise ValueError(str(exc)[:400]) from None
    else:
        raise ValueError("engine must be trino, clickhouse or mongodb.")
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
    try:
        events = app.mongo_events()
        if events is None:
            documents = None
        else:
            stats = events.database.command("collStats", events.name)
            documents = [dict(collection=events.name, documents=int(stats.get("count", 0)),
                              bytes=int(stats.get("storageSize", 0)), indexes=int(stats.get("nindexes", 0)),
                              index_bytes=int(stats.get("totalIndexSize", 0)))]
    except Exception:  # noqa: BLE001 - the event store is optional on this page, like ClickHouse
        documents = None
    return dict(iceberg=iceberg, clickhouse=serving, mongodb=documents, total_bytes=sum(t["bytes"] for t in iceberg),
                measured_at=datetime.now(timezone.utc).isoformat())


def preview(app, name: str) -> dict:
    match = re.fullmatch(r"(bronze|silver|gold)\.([a-z_][a-z0-9_]*)", name or "")
    if not match:
        raise ValueError("Pick a table such as silver.encounters.")
    return trino_table(app.trino, f"SELECT * FROM lakehouse.{match[1]}.{match[2]} LIMIT 20")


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
                         f"FROM lakehouse.bronze.patients_raw WHERE _batch_id={b} ORDER BY patient_id LIMIT 5")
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
