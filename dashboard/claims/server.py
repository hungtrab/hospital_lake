"""API of the stay dashboard and the sender of the replayed events.

History comes from Iceberg through Trino, live figures from ClickHouse, one stay's documents from MongoDB.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import secrets
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from dashboard.claims import views
from generators.stay_replay.sender import FAULTS, Sender
from spark.claims import predict
from spark.common import mongo as mongo_store
from spark.common.clickhouse import ClickHouse
from spark.common.trino import query

LOG = logging.getLogger(__name__)
# The alias keeps a column apart from a result of the same name: ClickHouse prefers the result in WHERE.
EVENTS = "hospital.stay_events AS e FINAL"
COUNTED = "outcome IN ('ACCEPTED', 'LATE')"


def kafka_sender(bootstrap: str, topic: str):
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=bootstrap.split(","), acks="all", retries=5, linger_ms=20)

    def send(messages):
        waiting = [producer.send(topic, key=key.encode(), value=value.encode()) for key, value in messages]
        producer.flush(timeout=60)
        done = [future.get(timeout=60) for future in waiting]
        return [(record.partition, record.offset) for record in done]

    return send


def replay_days(uri: str):
    import pyarrow.parquet as pq
    from pyarrow import fs

    from generators.hospital_model import object_store

    def load(day: dt.date):
        store, path = object_store(), f"{uri.split('://', 1)[1].rstrip('/')}/day={day}"
        if store.get_file_info(path).type == fs.FileType.NotFound:
            return []
        table = pq.read_table(path, filesystem=store, columns=["event_type", "stay_id", "payload"], partitioning=None)
        return list(zip(*(table.column(name).to_pylist() for name in table.column_names)))

    return load


class Application:
    def __init__(self):
        env = os.environ
        self.service_token, self.admin_token = env["HOSPITAL_SERVICE_TOKEN"], env["HOSPITAL_ADMIN_TOKEN"]
        self.clickhouse, self.trino_url = ClickHouse(retries=1), env["TRINO_URL"]
        self.mongo = mongo_store.settings("reader")
        self.warm_until = dt.date.fromisoformat(env.get("REPLAY_WARM_UNTIL", "2026-04-15"))
        self.sender = Sender(Path(env.get("HOSPITAL_STATE_DIR", "/state")) / "stay-replay.sqlite",
                             replay_days(env["REPLAY_URI"]),
                             kafka_sender(env["KAFKA_BOOTSTRAP_SERVERS"], env.get("CLAIMS_TOPIC", "hospital.stays")),
                             first=dt.date.fromisoformat(env.get("REPLAY_FIRST", "2026-04-01")),
                             last=dt.date.fromisoformat(env.get("REPLAY_LAST", "2026-06-30")),
                             per_minute=float(env.get("REPLAY_PER_MINUTE", "8")))
        self.sender_error = None
        self._cache: dict[str, tuple[float, object]] = {}
        self._locks: dict[str, threading.Lock] = {}

    # sender -------------------------------------------------------------------------------------------

    def produce(self):
        """Fill the first days, then send at the steady rate for ever; a broker outage is retried."""
        while True:
            try:
                self.sender.warm_up(self.warm_until)
                while True:
                    self.sender.tick(time.monotonic())
                    self.sender_error = None
                    time.sleep(0.5)
            except Exception as error:
                self.sender_error = type(error).__name__
                LOG.exception("job=stay_replay sending failed; trying again")
                time.sleep(5)

    # stores -------------------------------------------------------------------------------------------

    def cached(self, key: str, load: Callable, ttl: float):
        """One caller loads, the others wait; after an error the old answer stays until it works again."""
        with self._locks.setdefault(key, threading.Lock()):
            at, value = self._cache.get(key, (0.0, None))
            if value is not None and time.monotonic() - at < ttl:
                return value
            try:
                value = load()
            except Exception:
                if value is None:
                    raise
                LOG.exception("query %s failed; serving the previous answer", key)
            self._cache[key] = time.monotonic(), value
            return value

    def lake(self, sql: str, *names: str) -> list[dict]:
        return [dict(zip(names, row)) for row in query(self.trino_url, sql, timeout=60)]

    def names(self) -> dict[tuple[str, str], str]:
        return self.cached("names", lambda: {(r["kind"], r["code"]): r["name"] for r in self.lake(
            "SELECT kind, code, name FROM iceberg.gold.code_names", "kind", "code", "name")}, 6 * 3600)

    def name(self, kind: str, code: str) -> str:
        names = self.names()
        return names.get((kind, code)) or names.get((kind, code[:3])) or code

    # pages --------------------------------------------------------------------------------------------

    def baseline(self):
        return self.cached("baseline", lambda: self.lake(
            "SELECT specialty, in_hospital FROM iceberg.gold.stays_daily "
            "WHERE day = (SELECT max(day) FROM iceberg.gold.stays_daily)", "specialty", "in_hospital"), 3600)

    def past_days(self):
        return self.cached("past-days", lambda: self.lake(
            "SELECT CAST(day AS varchar), sum(admissions), sum(discharges), sum(deaths), sum(in_hospital) "
            "FROM iceberg.gold.stays_daily WHERE day >= (SELECT max(day) FROM iceberg.gold.stays_daily) - "
            "INTERVAL '44' DAY GROUP BY day ORDER BY day", "day", "admissions", "discharges", "deaths", "in_hospital"), 3600)

    def overview(self):
        def load():
            moves = self.clickhouse.rows(f"SELECT specialty, event_type, count() AS events FROM {EVENTS} "
                                         f"WHERE {COUNTED} GROUP BY specialty, event_type")
            live = self.clickhouse.rows(
                "SELECT toString(event_day) AS day, countIf(event_type = 'ADMISSION') AS admissions, "
                "countIf(event_type = 'DISCHARGE') AS discharges, countIf(event_type = 'DISCHARGE' AND died) AS deaths, "
                f"countIf(event_type = 'ADMISSION' AND urgent) AS urgent FROM {EVENTS} WHERE {COUNTED} "
                "GROUP BY event_day ORDER BY event_day")
            live = [{k: v if k == "day" else int(v) for k, v in row.items()} for row in live]
            groups = self.clickhouse.rows(
                f"SELECT diagnosis_group AS name, count() AS events FROM {EVENTS} WHERE {COUNTED} AND "
                "event_type = 'ADMISSION' GROUP BY diagnosis_group ORDER BY events DESC LIMIT 8")
            people = views.in_hospital(self.baseline(), moves)
            history = self.past_days()
            inside = sum(row["in_hospital"] for row in self.baseline())
            for row in live:
                inside += row["admissions"] - row["discharges"]
                row["in_hospital"] = inside
            return dict(status=self.status(), in_hospital=people, total=sum(people.values()),
                        days=[dict(r, live=False) for r in history] + [dict(r, live=True) for r in live],
                        groups=[dict(r, events=int(r["events"])) for r in groups])
        return self.cached("overview", load, 4)

    def status(self):
        return dict(self.sender.status(), error=self.sender_error, warm_until=str(self.warm_until))

    def live(self):
        def load():
            now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
            minutes = self.clickhouse.rows(
                "SELECT toString(toStartOfMinute(sent_at)) AS minute, count() AS events, "
                "countIf(outcome != 'ACCEPTED') AS faults "
                f"FROM {EVENTS} WHERE e.sent_at > now64() - INTERVAL 30 MINUTE GROUP BY minute")
            latest = self.clickhouse.rows(
                "SELECT kafka_partition AS partition, kafka_offset AS offset, event_type, toString(event_day) AS event_day, "
                "outcome, reasons, stay_id, hospital, specialty, "
                "urgent, sex, age, diagnosis, diagnosis_group, stay_days, ending, died, toString(sent_at) AS sent_at, "
                f"toString(processed_at) AS processed_at FROM {EVENTS} ORDER BY e.sent_at DESC LIMIT 40")
            recent = self.clickhouse.rows(f"SELECT toString(sent_at) AS sent_at, outcome FROM {EVENTS} "
                                          "WHERE e.sent_at > now64() - INTERVAL 10 MINUTE ORDER BY e.sent_at DESC LIMIT 400")
            totals = {r["outcome"]: int(r["events"]) for r in self.clickhouse.rows(
                f"SELECT outcome, count() AS events FROM {EVENTS} GROUP BY outcome")}
            delay = self.clickhouse.rows(
                "SELECT quantile(0.5)(dateDiff('millisecond', sent_at, processed_at)) / 1000 AS seconds "
                f"FROM {EVENTS} WHERE e.sent_at > now64() - INTERVAL 10 MINUTE")
            for row in latest:
                row["diagnosis_name"] = self.name("diagnosis", row["diagnosis"]) if row["diagnosis"] else ""
                row["hospital_name"] = self.name("hospital", row["hospital"]) if row["hospital"] else ""
            seconds = delay[0]["seconds"] if delay else None
            return dict(status=self.status(), now=now.isoformat(timespec="milliseconds"), recent=recent, minutes=views.per_minute(minutes, now), latest=latest, totals=totals,
                        delay_seconds=round(float(seconds), 1) if seconds and float(seconds) > 0 else None)
        return self.cached("live", load, 3)

    def history(self):
        figures = ("stays", "stay_days", "long_stays", "deaths", "urgent", "icu_stays", "icu_days", "cost")
        sums = ", ".join(f"CAST(sum({f}) AS double)" for f in figures)

        def group(table, keys, rest="", *, named=None):
            rows = self.lake(f"SELECT {', '.join(keys)}, {sums} FROM iceberg.gold.{table} "
                             f"GROUP BY {', '.join(str(i + 1) for i in range(len(keys)))} {rest}",
                             *(k.split(" AS ")[-1] for k in keys), *figures)
            if named:
                kind, key = named
                rows = [dict(r, name=self.name(kind, r[key])) for r in rows]
            return rows

        def load():
            top = "ORDER BY 2 DESC LIMIT 12"
            return dict(
                months=group("stays_monthly", ["CAST(month AS varchar) AS month"], "ORDER BY 1"),
                specialties=group("stays_monthly", ["specialty"], "ORDER BY 2 DESC"),
                diagnoses=group("stays_by_diagnosis", ["diagnosis_group"], "ORDER BY 2 DESC"),
                ages=group("stays_by_diagnosis", ["age_band", "sex"], "ORDER BY 1, 2"),
                procedures=group("stays_by_procedure", ["procedure_code"], top, named=("procedure", "procedure_code")),
                hospitals=group("stays_by_hospital", ["hospital"], top, named=("hospital", "hospital")),
                hospital_count=self.lake("SELECT count(*) FROM iceberg.gold.stays_by_hospital", "n")[0]["n"])
        return self.cached("history", load, 3600)

    def trace(self):
        """One stay of each layer's own tables, so that the page can show what Bronze, Silver and Gold make of it."""
        return dict(batch=self.cached("trace-batch", self.trace_batch, 6 * 3600),
                    stream=self.cached("trace-stream", self.trace_stream, 60))

    def trace_batch(self):
        day = self.past_days()[-2]["day"]
        silver = self.lake(f"SELECT {views.TRACE_SILVER} FROM iceberg.silver.stays WHERE discharged_on = DATE '{day}' "
                           "AND specialty = 'CLINICAL' AND stay_days BETWEEN 4 AND 9 ORDER BY stay_id LIMIT 1",
                           *views.TRACE_NAMES)[0]
        file, row = views.source_row(silver["stay_id"])
        bronze = self.lake(f"SELECT {', '.join(views.TRACE_SOURCE)} FROM iceberg.bronze.claims_raw "
                           f"WHERE _source_file = '{file}' AND _source_row = {row}", *views.TRACE_SOURCE)[0]
        gold = self.lake("SELECT CAST(day AS varchar), specialty, admissions, discharges, deaths, in_hospital FROM "
                         f"iceberg.gold.stays_daily WHERE day = DATE '{day}' AND specialty = '{silver['specialty']}'",
                         "day", "specialty", "admissions", "discharges", "deaths", "in_hospital")[0]
        return dict(bronze=bronze, silver=silver, gold=gold)

    def trace_stream(self):
        recent = "_kafka_timestamp > current_timestamp - INTERVAL '10' MINUTE"
        silver = self.lake(f"SELECT {views.TRACE_SILVER}, _kafka_partition, _kafka_offset FROM iceberg.silver.stay_events "
                           f"WHERE {recent} ORDER BY _kafka_timestamp DESC LIMIT 1", *views.TRACE_NAMES, "partition", "offset")
        if not silver:
            return None
        raw = self.lake("SELECT from_utf8(raw_payload) FROM iceberg.bronze.stay_events_raw WHERE "
                        f"{recent} AND _kafka_partition = {int(silver[0]['partition'])} "
                        f"AND _kafka_offset = {int(silver[0]['offset'])}", "raw")[0]["raw"]
        payload = json.loads(raw)["payload"]
        return dict(bronze={name: payload[name] for name in views.TRACE_SOURCE if name in payload}, silver=silver[0])

    def quality(self):
        def load():
            faults = self.sender.faults()
            decided = self.clickhouse.rows(
                f"SELECT kafka_partition, kafka_offset, outcome, reasons FROM {EVENTS} WHERE outcome != 'ACCEPTED'")
            decided = [dict(r, kafka_partition=int(r["kafka_partition"]), kafka_offset=int(r["kafka_offset"]))
                       for r in decided]
            known = {(f["partition"], f["offset"]) for f in faults}
            missing = [f for f in faults if (f["partition"], f["offset"]) not in
                       {(r["kafka_partition"], r["kafka_offset"]) for r in decided}]
            if missing:                        # a fault the stream accepted is in the store, with outcome ACCEPTED
                where = " OR ".join(f"(kafka_partition = {int(f['partition'])} AND kafka_offset = {int(f['offset'])})"
                                    for f in missing[:200])
                decided += [dict(r, kafka_partition=int(r["kafka_partition"]), kafka_offset=int(r["kafka_offset"]))
                            for r in self.clickhouse.rows("SELECT kafka_partition, kafka_offset, outcome, reasons "
                                                          f"FROM {EVENTS} WHERE {where}")]
            result = views.compare_faults(faults, decided, time.time())
            natural: dict[str, int] = {}
            for row in decided:
                if (row["kafka_partition"], row["kafka_offset"]) not in known and row["outcome"] == "REJECTED":
                    for reason in row["reasons"]:
                        natural[reason] = natural.get(reason, 0) + 1
            order = {kind: i for i, kind in enumerate(FAULTS)}
            return dict(result, faults=result["faults"][:60], kinds=sorted(result["kinds"], key=lambda k: order[k["kind"]]),
                        stream_source_errors=natural, source=self.source_quality())
        return self.cached("quality", load, 3)

    def source_quality(self):
        return self.cached("source-quality", lambda: {r["reason"]: r["rows"] for r in self.lake(
            "SELECT reason, sum(rows) FROM iceberg.gold.claims_quality GROUP BY reason", "reason", "rows")}, 3600)

    def send_faults(self):
        sent = self.sender.send_faults()
        self._cache.pop("quality", None)
        return dict(sent=sent)

    def stay(self, stay_id: str):
        stay_id = views.stay_id(stay_id)
        rows = self.clickhouse.rows(
            "SELECT event_id, event_type, toString(event_day) AS event_day, outcome, reasons, hospital, specialty, urgent, sex, "
            "age, diagnosis, diagnosis_group, stay_days, procedure_code, icu_days, cost, ending, died, toString(sent_at) AS sent_at "
            f"FROM {EVENTS} WHERE stay_id = '{stay_id}' ORDER BY e.sent_at LIMIT 20")
        for row in rows:
            row.update({f"{field}_name": self.name(kind, row[column]) if row[column] else "" for field, kind, column in
                        (("diagnosis", "diagnosis", "diagnosis"), ("hospital", "hospital", "hospital"),
                         ("procedure", "procedure", "procedure_code"))})
        return dict(stay_id=stay_id, events=rows, documents=self.documents(stay_id))

    def documents(self, stay_id: str):
        if not self.mongo:
            return []
        try:
            client = mongo_store.connect(self.mongo, timeout_ms=3000)
            try:
                return [{k: v for k, v in d.items() if k != "stored_at"} for d in
                        client[self.mongo["database"]]["stay_events"].find({"stay_id": stay_id}).limit(5)]
            finally:
                client.close()
        except Exception:
            LOG.exception("MongoDB lookup failed")
            return None

    def model(self):
        return self.cached("model", lambda: predict.load(os.environ["MODEL_URI"]), 600)

    def model_card(self):
        model = self.model()
        return dict(metrics=model["metrics"], options=predict.options(model))

    def predict(self, values):
        return predict.predict(self.model(), values)


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(35)

    def log_message(self, fmt, *args):
        if self.path != "/healthz":
            LOG.info("%s %s", self.command, urlsplit(self.path).path)

    def reply(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False, allow_nan=False, default=str).encode()
        self.send_response(status)
        for name, value in (("Content-Type", "application/json; charset=utf-8"), ("Content-Length", str(len(body))),
                            ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff")):
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def authorized(self, header, token):
        return secrets.compare_digest(self.headers.get(header, "").encode(), token.encode())

    def answer(self, work):
        try:
            self.reply(200, work())
        except ValueError as error:
            self.reply(400, dict(error=str(error)))
        except Exception:
            LOG.exception("request failed: %s", urlsplit(self.path).path)
            self.reply(503, dict(error="Chưa lấy được dữ liệu. Trang sẽ tự thử lại."))

    def do_GET(self):
        url, app = urlsplit(self.path), self.server.app
        if url.path == "/healthz":
            return self.reply(200, dict(status="ok"))
        if not self.authorized("X-Backend-Token", app.service_token):
            return self.reply(401, dict(error="Unauthorized"))
        values = {k: v[0] for k, v in parse_qs(url.query, max_num_fields=20).items()}
        pages = {"/api/overview": app.overview, "/api/live": app.live, "/api/history": app.history,
                 "/api/quality": app.quality, "/api/trace": app.trace, "/api/stay": lambda: app.stay(values.get("id", "")),
                 "/api/model": app.model_card, "/api/predict": lambda: app.predict(values)}
        if url.path not in pages:
            return self.reply(404, dict(error="Not found"))
        self.answer(pages[url.path])

    def do_POST(self):
        app = self.server.app
        if not self.authorized("X-Backend-Token", app.service_token) or \
                not self.authorized("X-Admin-Token", app.admin_token):
            return self.reply(401, dict(error="Unauthorized"))
        if urlsplit(self.path).path != "/api/faults":
            return self.reply(404, dict(error="Not found"))
        self.answer(app.send_faults)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    server = ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8088"))), Handler)
    server.app = Application()
    threading.Thread(target=server.app.produce, daemon=True).start()
    LOG.info("stay dashboard API ready")
    server.serve_forever()


if __name__ == "__main__":
    main()
