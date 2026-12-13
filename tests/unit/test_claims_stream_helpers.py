"""Helpers of spark/claims/stream.py that run in every make test (the Iceberg test needs RUN_ICEBERG_TESTS=1).

ensure_tables, _append and _tidy are checked through the SQL they send to a
recording session; serving_row is pure.
"""
import datetime as dt
import unittest
from unittest import mock

from spark.claims import stream

NOW = dt.datetime(2026, 12, 13, 12, 0, tzinfo=dt.timezone.utc)


class Recorder:
    def __init__(self):
        self.statements = []

    def sql(self, statement):
        self.statements.append(" ".join(statement.split()))
        return mock.Mock(first=lambda: (25, 3))


def row(**overrides):
    values = {name: None for name in stream.COLUMNS}
    values.update(event_id="ev-1", event_type="DISCHARGE", event_day=dt.date(2026, 12, 12), outcome="ACCEPTED",
                  reasons=[], stay_id="S1", hospital="H1", specialty="CARDIOLOGY", urgent=True, sex="F", age=64,
                  admitted_on=dt.date(2026, 12, 2), diagnosis="I21", diagnosis_group="circulatory",
                  discharged_on=dt.date(2026, 12, 12), stay_days=10, procedure_code="0211", icu_days=2,
                  cost=1234.5, ending="home", died=False, partition=1, offset=99,
                  sent_at=NOW, value=b"{}", raw="{}", source="sus")
    values.update(overrides)
    return values


class ServingRowTests(unittest.TestCase):
    def test_an_accepted_event_keeps_its_values_with_kafka_coordinates(self):
        result = stream.serving_row(row(), processed_at=NOW)
        self.assertEqual((result["age"], result["cost"], result["urgent"]), (64, 1234.5, True))
        self.assertEqual((result["event_day"], result["admitted_on"]), ("2026-12-12", "2026-12-02"))
        self.assertEqual((result["kafka_partition"], result["kafka_offset"], result["processed_at"]), (1, 99, NOW))
        self.assertNotIn("discharged_on", result)

    def test_missing_text_becomes_empty_because_clickhouse_text_is_not_nullable(self):
        result = stream.serving_row(row(event_type="ADMISSION", procedure_code=None, ending=None, diagnosis=None),
                                    processed_at=NOW)
        self.assertEqual((result["procedure_code"], result["ending"], result["diagnosis"]), ("", "", ""))

    def test_a_rejected_event_drops_values_that_may_not_fit_their_types(self):
        result = stream.serving_row(row(outcome="REJECTED", reasons=["BAD_AGE"], age=-4, admitted_on=None),
                                    processed_at=NOW)
        self.assertEqual({name: result[name] for name in ("age", "stay_days", "icu_days", "cost", "urgent", "died")},
                         dict.fromkeys(("age", "stay_days", "icu_days", "cost", "urgent", "died")))
        self.assertIsNone(result["admitted_on"])
        self.assertEqual(result["reasons"], ["BAD_AGE"])


class TableTests(unittest.TestCase):
    def test_ensure_tables_creates_three_tables_with_their_partitions(self):
        session = Recorder()
        stream.ensure_tables(session)
        namespaces = [s for s in session.statements if s.startswith("CREATE NAMESPACE")]
        tables = {s.split()[5]: s for s in session.statements if s.startswith("CREATE TABLE")}
        self.assertEqual(namespaces, ["CREATE NAMESPACE IF NOT EXISTS iceberg.bronze",
                                      "CREATE NAMESPACE IF NOT EXISTS iceberg.silver"])
        self.assertEqual(set(tables), {stream.BRONZE, stream.SILVER, stream.QUARANTINE})
        self.assertIn("PARTITIONED BY (days(_kafka_timestamp))", tables[stream.BRONZE])
        self.assertIn("PARTITIONED BY (days(event_day))", tables[stream.SILVER])
        self.assertNotIn("PARTITIONED BY", tables[stream.QUARANTINE])
        self.assertTrue(all("'format-version'='2'" in s and "_kafka_offset bigint" in s for s in tables.values()))

    def test_a_first_attempt_appends_directly(self):
        rows = mock.Mock()
        stream._append(rows, stream.SILVER, [(0, 1, 5)], retried=False)
        rows.writeTo.assert_called_once_with(stream.SILVER)
        rows.writeTo.return_value.append.assert_called_once()
        rows.sparkSession.sql.assert_not_called()

    def test_a_retried_batch_inserts_only_offsets_not_yet_in_the_table(self):
        rows = mock.Mock(columns=["event_id", "_kafka_partition", "_kafka_offset"])
        stream._append(rows, stream.BRONZE, [(0, 10, 20), (3, 7, 7)], retried=True)
        rows.writeTo.assert_not_called()
        rows.createOrReplaceTempView.assert_called_once_with("_stay_events_raw")
        statement = " ".join(rows.sparkSession.sql.call_args.args[0].split())
        self.assertTrue(statement.startswith(f"INSERT INTO {stream.BRONZE} (event_id, _kafka_partition, "
                                             "_kafka_offset) SELECT"))
        self.assertIn("(t._kafka_partition = 0 AND t._kafka_offset BETWEEN 10 AND 20) OR "
                      "(t._kafka_partition = 3 AND t._kafka_offset BETWEEN 7 AND 7)", statement)
        self.assertIn("WHERE NOT EXISTS", statement)

    def test_tidy_rewrites_recent_silver_days_and_expires_versions_older_than_an_hour(self):
        session = Recorder()
        with self.assertLogs(stream.LOG, "INFO") as logs:
            stream._tidy(session, dt.date(2026, 12, 13), now=NOW)
        rewrites = [s for s in session.statements if "rewrite_data_files" in s]
        expiries = [s for s in session.statements if "expire_snapshots" in s]
        self.assertEqual(len(rewrites), 3)
        self.assertEqual(len(expiries), 3)
        silver = next(s for s in rewrites if f"'{stream.SILVER}'" in s)
        self.assertIn("where => \"event_day >= DATE '2026-12-09'\"", silver)
        self.assertNotIn("where =>", next(s for s in rewrites if f"'{stream.BRONZE}'" in s))
        self.assertTrue(all("older_than => TIMESTAMP '2026-12-13 11:00:00'" in s
                            and f"retain_last => {stream.KEPT_SNAPSHOTS}" in s for s in expiries))
        self.assertTrue(any("files_before=25 files_after=3" in line for line in logs.output))


if __name__ == "__main__":
    unittest.main()
