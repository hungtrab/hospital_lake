"""Build checked-in Grafana dashboards from the repository's serving contracts."""

import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
TRINO = {"type": "trino-datasource", "uid": "hospital-trino"}
CLICKHOUSE = {"type": "grafana-clickhouse-datasource", "uid": "hospital-clickhouse"}
PROMETHEUS = {"type": "prometheus", "uid": "hospital-prometheus"}

# The published stays cover January 2025 to June 2026 (docs/stays.md). These are days of the records, not today's
# clock, so relative "now-30d" ranges would render empty.
HISTORY_FROM, HISTORY_TO = "2025-01-01T00:00:00Z", "2026-05-01T00:00:00Z"    # the replay is in April 2026
RECENT_FROM = "2026-02-15T00:00:00Z"
LAST_DAY = "(SELECT max(day) FROM iceberg.gold.stays_daily)"
EVENTS = "hospital.stay_events FINAL"
COUNTED = "outcome IN ('ACCEPTED', 'LATE')"
# As in spark/claims/batch.py, age_band.
AGE_BANDS = {"0-19": "0_19", "20-39": "20_39", "40-59": "40_59", "60-79": "60_79", "80+": "80_up"}
DAYS = "SELECT CAST(day AS timestamp) AS time"
MONTHS = "SELECT CAST(month AS timestamp) AS time"


def panel(number, title, source, sql, *, kind="timeseries", y=0, x=0, width=12, unit=None):
    # Both plugins read numeric formats (0=time series, 1=table); left unset,
    # the backend treats stat and table queries as time series.
    target = {"refId": "A", "format": 0 if kind == "timeseries" else 1}
    if source == CLICKHOUSE:
        target.update({"rawSql": sql, "editorType": "sql", "queryType": "table"})
    else:
        target["rawSQL"] = sql
    result = {
        "id": number, "title": title, "type": kind, "datasource": source,
        "targets": [target], "gridPos": {"h": 8, "w": width, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": []},
        "options": {},
    }
    if kind == "stat":
        result["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}}
        result["gridPos"]["h"] = 5
        # Grafana paints every value over 80 red unless told otherwise; these numbers are neither good nor bad.
        result["fieldConfig"]["defaults"]["color"] = {"mode": "fixed", "fixedColor": "#4fb3b8"}
    return result


def dashboard(uid, title, panels, *, refresh="", from_time="now-30d", to_time="now"):
    return {
        "uid": uid, "title": title, "schemaVersion": 39, "version": 1,
        "editable": False, "tags": ["HospitalLake", "SIH-SUS"],
        "timezone": "utc", "time": {"from": from_time, "to": to_time},
        "refresh": refresh, "panels": panels, "templating": {"list": []},
    }


def metric(number, title, expr, *, legend="", y=0, x=0, unit=None, about=None):
    """A Prometheus panel."""
    result = panel(number, title, PROMETHEUS, "", y=y, x=x, unit=unit)
    result["targets"] = [dict(refId="A", expr=expr, legendFormat=legend, range=True)]
    if about:
        result["description"] = about
    return result


def build():
    """Gold comes from spark/claims/batch.py and fold.py, hospital.stay_events from spark/claims/stream.py."""
    last = f"FROM iceberg.gold.stays_daily WHERE day = {LAST_DAY}"
    recent = f"FROM iceberg.gold.stays_daily WHERE day >= {LAST_DAY} - INTERVAL '44' DAY GROUP BY day ORDER BY day"
    overview = dashboard("hospital-overview", "Hospital Overview", [
        panel(1, "In hospital (last batch day)", TRINO, f"SELECT sum(in_hospital) AS people {last}", kind="stat", width=6),
        panel(2, "Admitted (last batch day)", TRINO, f"SELECT sum(admissions) AS admissions {last}", kind="stat", x=6, width=6),
        panel(3, "Discharged (last batch day)", TRINO, f"SELECT sum(discharges) AS discharges {last}", kind="stat", x=12, width=6),
        panel(4, "Deaths (last batch day)", TRINO, f"SELECT sum(deaths) AS deaths {last}", kind="stat", x=18, width=6),
        panel(5, "People in hospital", TRINO, f"{DAYS}, sum(in_hospital) AS people {recent}", y=5),
        panel(6, "Admitted and discharged per day", TRINO,
              f"{DAYS}, sum(admissions) AS admissions, sum(discharges) AS discharges {recent}", y=5, x=12),
        panel(7, "In hospital by ward type (last batch day)", TRINO,
              f"SELECT specialty, in_hospital, admissions, discharges {last} ORDER BY in_hospital DESC", kind="table", y=13, width=24),
    ], refresh="5m", from_time=RECENT_FROM, to_time=HISTORY_TO)

    minutes = "sent_at >= now() - INTERVAL 1 HOUR GROUP BY time ORDER BY time"
    realtime = dashboard("realtime-operations", "Realtime Operations", [
        panel(1, "Events in the last 5 minutes", CLICKHOUSE,
              f"SELECT count() AS events FROM {EVENTS} WHERE sent_at >= now() - INTERVAL 5 MINUTE", kind="stat", width=6),
        panel(2, "Current day of the stream: admitted", CLICKHOUSE,
              f"SELECT countIf(event_type = 'ADMISSION') AS admissions FROM {EVENTS} WHERE {COUNTED} AND event_day = "
              "(SELECT max(event_day) FROM hospital.stay_events WHERE outcome = 'ACCEPTED')", kind="stat", x=6, width=6),
        panel(3, "Bad events caught in the last hour", CLICKHOUSE,
              f"SELECT count() AS events FROM {EVENTS} WHERE outcome != 'ACCEPTED' AND sent_at >= now() - INTERVAL 1 HOUR",
              kind="stat", x=12, width=6),
        panel(4, "Median delay, sender to ClickHouse", CLICKHOUSE,
              "SELECT quantile(0.5)(dateDiff('millisecond', sent_at, processed_at)) / 1000 AS seconds "
              f"FROM {EVENTS} WHERE sent_at >= now() - INTERVAL 10 MINUTE", kind="stat", x=18, width=6, unit="s"),
        panel(5, "Events per minute by outcome", CLICKHOUSE,
              "SELECT toStartOfMinute(sent_at) AS time, countIf(outcome = 'ACCEPTED') AS accepted, countIf(outcome = 'LATE') AS late, "
              f"countIf(outcome = 'DUPLICATE') AS duplicate, countIf(outcome = 'REJECTED') AS rejected FROM {EVENTS} WHERE {minutes}", y=5),
        panel(6, "Delay per minute (median)", CLICKHOUSE,
              "SELECT toStartOfMinute(sent_at) AS time, quantile(0.5)(dateDiff('millisecond', sent_at, processed_at)) / 1000 AS seconds "
              f"FROM {EVENTS} WHERE {minutes}", y=5, x=12, unit="s"),
        panel(7, "Newest events", CLICKHOUSE,
              f"SELECT sent_at, event_type, stay_id, toString(event_day) AS day, outcome FROM {EVENTS} ORDER BY sent_at DESC LIMIT 15",
              kind="table", y=13),
        panel(8, "Why events were rejected", CLICKHOUSE,
              f"SELECT arrayJoin(reasons) AS reason, count() AS events FROM {EVENTS} WHERE outcome = 'REJECTED' "
              "GROUP BY reason ORDER BY events DESC", kind="table", y=13, x=12),
    ], refresh="5s", from_time="now-1h")

    # Whole months only: the running one would look like a collapse.
    months = (f"FROM iceberg.gold.stays_monthly WHERE month < date_trunc('month', {LAST_DAY} + INTERVAL '1' DAY) "
              "GROUP BY month ORDER BY month")
    historical = dashboard("historical-analytics", "Historical Analytics", [
        panel(1, "Stays per month", TRINO, f"{MONTHS}, sum(stays) AS stays {months}"),
        panel(2, "Mean length of stay", TRINO,
              f"{MONTHS}, CAST(sum(stay_days) AS double) / nullif(sum(stays), 0) AS days {months}", x=12),
        panel(3, "People in hospital per day", TRINO,
              f"{DAYS}, sum(in_hospital) AS people FROM iceberg.gold.stays_daily GROUP BY day ORDER BY day", y=8),
        panel(4, "Share of deaths", TRINO,
              f"{MONTHS}, CAST(sum(deaths) AS double) / nullif(sum(stays), 0) AS deaths {months}", y=8, x=12, unit="percentunit"),
        panel(5, "Stays by disease group", TRINO,
              "SELECT diagnosis_group, sum(stays) AS stays, CAST(sum(stay_days) AS double) / nullif(sum(stays), 0) AS mean_days "
              "FROM iceberg.gold.stays_by_diagnosis GROUP BY diagnosis_group ORDER BY stays DESC", kind="table", y=16),
        panel(6, "Source rows set aside, by reason", TRINO,
              "SELECT reason, sum(rows) AS found FROM iceberg.gold.claims_quality WHERE reason <> 'ALL' GROUP BY reason ORDER BY found DESC",
              kind="table", y=16, x=12),
    ], from_time=HISTORY_FROM, to_time=HISTORY_TO)

    bands = ", ".join(f"CAST(sum(CASE WHEN age_band = '{band}' THEN long_stays END) AS double) / "
                      f"nullif(sum(CASE WHEN age_band = '{band}' THEN stays END), 0) AS age_{name}"
                      for band, name in AGE_BANDS.items())
    advanced = dashboard("advanced-analytics", "Advanced Analytics", [
        panel(1, "Share of stays over 3 days, by disease group and age", TRINO,
              f"SELECT diagnosis_group, {bands} FROM iceberg.gold.stays_by_diagnosis GROUP BY diagnosis_group ORDER BY diagnosis_group",
              kind="table", width=24, unit="percentunit"),
        panel(2, "Mean stay and cost by ward type", TRINO,
              "SELECT specialty, sum(stays) AS stays, CAST(sum(stay_days) AS double) / nullif(sum(stays), 0) AS mean_days, "
              "sum(cost) / nullif(sum(stays), 0) AS mean_cost, CAST(sum(icu_stays) AS double) / nullif(sum(stays), 0) AS icu_share "
              "FROM iceberg.gold.stays_monthly GROUP BY specialty ORDER BY stays DESC", kind="table", y=8, width=24),
    ], from_time=HISTORY_FROM, to_time=HISTORY_TO)

    driver_and_executors = 'namespace="hospital-lake",pod=~"claims-?stream-.*",container!="",container!="POD"'
    monitoring = dashboard("pipeline-monitoring", "Pipeline Monitoring", [
        metric(1, "Kafka lag (events not processed yet)", "sum by (partition) (hospital_kafka_lag)", legend="partition {{partition}}"),
        metric(2, "Events arriving in Kafka per minute", "60 * sum(rate(hospital_kafka_end_offset[5m]))", legend="events", x=12),
        metric(3, "Micro-batch duration", "hospital_stream_batch_duration_seconds", legend="{{query}}", y=8, unit="s"),
        metric(4, "Rows read by Spark per second", "hospital_stream_processed_rows_per_second", legend="{{query}}", y=8, x=12,
               about="Spark can read one micro-batch several times inside foreachBatch, so this is not the number of events."),
        metric(5, "Stream running", 'up{job="hospital-stream"} * hospital_stream_active', legend="1 = running", y=16),
        metric(6, "Kafka answers the monitor", "hospital_kafka_probe_success", legend="1 = yes", y=16, x=12),
        metric(7, "Stream memory by pod", f"sum by (pod) (container_memory_working_set_bytes{{{driver_and_executors}}})",
               legend="{{pod}}", y=24, unit="bytes"),
        metric(8, "Stream CPU cores by pod", f"sum by (pod) (rate(container_cpu_usage_seconds_total{{{driver_and_executors}}}[5m]))",
               legend="{{pod}}", y=24, x=12),
    ], refresh="10s", from_time="now-30m")
    return {
        "hospital-overview.json": overview,
        "realtime-operations.json": realtime,
        "historical-analytics.json": historical,
        "pipeline-monitoring.json": monitoring,
        "advanced-analytics.json": advanced,
    }


def main():
    output = HERE / "dashboards"
    output.mkdir(exist_ok=True)
    for filename, value in build().items():
        (output / filename).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
