"""Keep generated Grafana assets aligned with the implemented Gold contract."""

import json
import re
import unittest
from pathlib import Path

import yaml

from dashboard.grafana.build_dashboards import CLICKHOUSE, TRINO, PROMETHEUS, build


ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS = ROOT / "dashboard" / "grafana" / "dashboards"
SQL_WORDS = {"select", "from", "where", "group", "by", "order", "desc", "limit", "as", "cast", "double", "timestamp", "case",
             "when", "date_trunc", "then", "end", "sum", "avg", "max", "nullif", "interval", "day"}
FIGURES = {"stays", "stay_days", "long_stays", "deaths", "urgent", "icu_stays", "icu_days", "cost"}
# What spark/claims/batch.py writes; its own tests (test_claims_batch.py) check these columns.
GOLD = {"stays_daily": {"day", "specialty", "admissions", "urgent", "discharges", "deaths", "in_hospital"},
        "stays_monthly": {"month", "specialty"} | FIGURES, "stays_by_diagnosis": {"diagnosis_group", "age_band", "sex"} | FIGURES,
        "claims_quality": {"source_file", "reason", "rows"}}


def stay_event_columns():
    ddl = (ROOT / "sql" / "clickhouse" / "create_stay_events.sql").read_text(encoding="utf-8")
    return set(re.findall(r"^    (\w+) [A-Z]", ddl, re.M))


class GrafanaDashboardTests(unittest.TestCase):
    def test_generated_files_are_current_and_queries_are_live(self):
        definitions = build()
        self.assertEqual(set(definitions), {path.name for path in DASHBOARDS.glob("*.json")})
        for filename, expected in definitions.items():
            actual = json.loads((DASHBOARDS / filename).read_text(encoding="utf-8"))
            self.assertEqual(actual, expected)
            self.assertTrue(actual["panels"])
            for panel in actual["panels"]:
                self.assertIn(panel["datasource"], (TRINO, CLICKHOUSE, PROMETHEUS))
                query = panel["targets"][0]
                if panel['datasource'] == PROMETHEUS:
                    self.assertRegex(query['expr'], 'hospital_|container_')
                    continue
                sql = query.get("rawSQL", query.get("rawSql"))
                self.assertIn("SELECT", sql)
                self.assertIn("FROM", sql)
                self.assertNotIn("SELECT 1", sql)

    def test_trino_panels_only_reference_gold_columns(self):
        for definition in build().values():
            for panel in definition["panels"]:
                if panel["datasource"] != TRINO:
                    continue
                sql = panel["targets"][0]["rawSQL"]
                tables = re.findall(r"iceberg\.gold\.(\w+)", sql)
                self.assertTrue(tables, panel["title"])
                allowed = set().union(*(GOLD[table] for table in tables)) | SQL_WORDS
                self.assertNotIn(" / sum(", sql)            # a division by zero would empty the panel
                aliases = {alias.lower() for alias in re.findall(r"\bAS (\w+)", sql)}
                bare = re.sub(r"'[^']*'|iceberg\.gold\.\w+|\bAS \w+", " ", sql)
                # An alias may only be reused for ordering, so it cannot hide a bad column.
                selected, _, ordering = bare.partition("ORDER BY")
                for word in re.findall(r"[A-Za-z_]\w*", selected):
                    self.assertIn(word.lower(), allowed, f'{panel["title"]}: {sql}')
                for word in re.findall(r"[A-Za-z_]\w*", ordering):
                    self.assertIn(word.lower(), allowed | aliases, f'{panel["title"]}: {sql}')

    def test_rates_are_doubles_because_decimals_reach_grafana_as_strings(self):
        for definition in build().values():
            for panel in definition["panels"]:
                if panel["datasource"] == TRINO and " / " in panel["targets"][0]["rawSQL"]:
                    self.assertRegex(panel["targets"][0]["rawSQL"], r"AS double\) / |sum\(cost\) / ", panel["title"])

    def test_clickhouse_panels_use_the_table_of_the_stream(self):
        known = stay_event_columns()
        self.assertIn("sent_at", known)
        for definition in build().values():
            for panel in definition["panels"]:
                if panel["datasource"] != CLICKHOUSE:
                    continue
                sql = panel["targets"][0]["rawSql"]
                self.assertIn("FROM hospital.stay_events", sql)
                used = set(re.findall(r"\b[a-z]+_[a-z_]+\b", re.sub(r"'[^']*'|hospital\.stay_events", " ", sql)))
                self.assertLessEqual(used, known, panel["title"])

    def test_monitoring_covers_lag_processing_and_resources(self):
        text = " ".join(p["targets"][0]["expr"] for p in build()["pipeline-monitoring.json"]["panels"])
        for name in ("hospital_kafka_lag", "hospital_stream_batch_duration_seconds", "hospital_stream_active",
                     "container_memory_working_set_bytes", "container_cpu_usage_seconds_total"):
            self.assertIn(name, text)

    def test_panel_ids_are_unique_and_layout_fits_grid(self):
        for name, definition in build().items():
            ids = [panel["id"] for panel in definition["panels"]]
            self.assertEqual(len(ids), len(set(ids)), name)
            for panel in definition["panels"]:
                self.assertLessEqual(panel["gridPos"]["x"] + panel["gridPos"]["w"], 24, panel["title"])

    def test_every_query_declares_its_result_format(self):
        for definition in build().values():
            for panel in definition["panels"]:
                if panel['datasource'] == PROMETHEUS:
                    self.assertTrue(panel['targets'][0]['range'])
                    continue
                expected = 0 if panel["type"] == "timeseries" else 1
                self.assertEqual(panel["targets"][0]["format"], expected, panel["title"])

    def test_history_covers_the_published_months(self):
        from spark.claims import batch
        dashboards = build()
        self.assertEqual(dashboards["historical-analytics.json"]["time"]["from"], f"{batch.FIRST_DAY}T00:00:00Z")
        self.assertEqual(dashboards["hospital-overview.json"]["time"]["to"], dashboards["historical-analytics.json"]["time"]["to"])

    def test_datasource_uids_match_provisioning(self):
        provisioned = yaml.safe_load(
            (ROOT / "dashboard" / "grafana" / "provisioning" / "datasources" / "hospital.yaml").read_text(encoding="utf-8")
        )["datasources"]
        by_uid = {source["uid"]: source["type"] for source in provisioned}
        for source in (TRINO, CLICKHOUSE, PROMETHEUS):
            self.assertEqual(by_uid[source["uid"]], source["type"])

    def test_grafana_never_blocks_compose_for_older_env_files(self):
        compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
        grafana = compose["services"]["grafana"]
        self.assertNotIn(":?", json.dumps(grafana["environment"]))
        self.assertTrue(all(port.startswith("127.0.0.1:") for port in grafana["ports"]))


if __name__ == "__main__":
    unittest.main()
