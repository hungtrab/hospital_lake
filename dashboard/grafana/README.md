# Grafana

Run `make dashboard-build` after editing panel SQL in `build_dashboards.py`; the JSON in `dashboards/` is generated and
provisioned without any step in the UI. On the cluster Grafana is served by the website's gateway at `/grafana/` and
has its own login (`GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASSWORD` in the Kubernetes Secret).

| Dashboard | Source | Shows |
|---|---|---|
| Hospital Overview | Trino, `gold.stays_daily` | people in hospital, admitted, discharged, by ward type |
| Realtime Operations | ClickHouse, `hospital.stay_events` | events per minute by outcome, delay, newest events, rejected reasons |
| Historical Analytics | Trino, `gold.stays_monthly`, `stays_by_diagnosis`, `claims_quality` | stays, length, deaths, disease groups |
| Advanced Analytics | Trino, `gold.stays_by_diagnosis`, `stays_monthly` | long stays by disease and age, cost and ICU share |
| Pipeline Monitoring | Prometheus | Kafka lag, micro-batch time, stream state, memory and CPU of the stream |

The tables come from `spark/claims` (see [stays.md](../../docs/stays.md)). Days in the Trino panels are days of the
published records (January 2025 to June 2026), so those dashboards have a fixed time range. The stream counts late,
duplicate and rejected events itself, so these come from ClickHouse, not from Spark's state counters.

Historical Analytics includes the last, still running month of batch; its point is lower than the others.

`make dashboard-smoke` runs every Trino panel through Grafana and fails on an error, an empty result or a chart without
a number. `python -m unittest discover -s tests/unit -p "test_grafana_*.py" -v` checks that the JSON is current and that
panels use only columns that exist. Grafana installs its plugins in the background after it reports healthy.
