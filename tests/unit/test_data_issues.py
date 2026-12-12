"""Needs-attention page: which quarantine reasons are listed and how the groups are merged."""
import re
import unittest
from datetime import datetime, timezone
from pathlib import Path

from dashboard.hospital import data_issues, server

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


def row(code, value, last_seen, rows=3, total_groups=1, total_rows=3, source='stream', category='catalog'):
    return [category, code, value, source, 'events', rows, '2026-12-01T00:00:00Z', last_seen, 'E1',
            total_groups, total_rows]


class CodesTests(unittest.TestCase):
    def test_every_listed_code_is_produced_by_a_spark_job(self):
        produced = set()
        for path in (ROOT / 'spark').rglob('*.py'):
            produced.update(re.findall(r'\b[A-Z][A-Z_]{5,}\b', path.read_text(encoding='utf-8')))
        self.assertEqual(sorted(set(data_issues.CODES) - produced), [])

    def test_every_listed_code_has_a_label_in_both_languages(self):
        text = (ROOT / 'dashboard/hospital/static/i18n.js').read_text(encoding='utf-8')
        for code in data_issues.CODES:
            self.assertEqual(text.count(f'"issues.code.{code}"'), 2, code)

    def test_garbage_and_cascade_codes_are_not_listed(self):
        for code in ('INVALID_JSON', 'INVALID_VITAL', 'INVALID_HEART_RATE', 'UNKNOWN_ENCOUNTER',
                     'UNKNOWN_PATIENT', 'DUPLICATE_KEY', 'MISSING_EVENT_ID'):
            self.assertNotIn(code, data_issues.CODES)

    def test_each_source_reads_its_table_and_filters_the_codes(self):
        for table, statement in data_issues.SOURCES:
            self.assertIn(table, statement)
            self.assertIn("'UNKNOWN_DEPARTMENT'", statement)
            self.assertIn(f'LIMIT {data_issues.LIMIT}', statement)
        self.assertIn("'$.payload.department'", data_issues.STREAM_QUARANTINE)
        self.assertIn("'$.event_type'", data_issues.STREAM_QUARANTINE)
        self.assertIn("'$.department'", data_issues.BATCH_QUARANTINE)

    def test_silver_quarantine_rows_keep_their_part(self):
        # The nightly recompute writes stream rows into silver.quarantine; they are labelled stream.
        self.assertIn("coalesce(_source, 'batch')", data_issues.BATCH_QUARANTINE)
        self.assertRegex(data_issues.BATCH_QUARANTINE, r"GROUP BY 2, 4, 5|GROUP BY 2, 3, 4, 5")
        self.assertIn('KEY_EXISTS_IN_BATCH', data_issues.LOGIC)

    def test_logic_problems_are_one_group_per_code(self):
        # 27,936 batch encounters ending before they start must be one line, not 27,936.
        self.assertIn('ELSE NULL END', data_issues.BATCH_QUARANTINE)
        self.assertIn('GROUP BY 2, 3, 4, 5', data_issues.BATCH_QUARANTINE)
        self.assertIn('GROUP BY 2\n', data_issues.STREAM_REJECTED)
        self.assertIn('min(encounter_id)', data_issues.STREAM_REJECTED)


class CollectTests(unittest.TestCase):
    def test_merges_sources_newest_first_with_totals(self):
        answers = {
            'stream_events_quarantine': [row('UNKNOWN_DEPARTMENT', 'ICU2', '2026-12-11T11:00:00Z',
                                             rows=1240, total_groups=450, total_rows=5000)],
            'realtime_rejected': [row('EVENT_AFTER_DISCHARGE', 'E9', '2026-12-09T08:00:00Z', category='logic')],
            'silver.quarantine': [row('UNKNOWN_LAB_TEST', 'XYZ', '2026-12-11T11:30:00.000Z', source='batch')],
        }

        def sql(statement):
            return next(rows for table, rows in answers.items() if table in statement)

        result = data_issues.collect(sql, now=NOW)
        self.assertEqual([g['value'] for g in result['groups']], ['XYZ', 'ICU2', 'E9'])
        self.assertEqual(result['total_groups'], 452)
        self.assertEqual(result['total_rows'], 5006)
        self.assertEqual(result['shown'], 3)
        self.assertEqual(result['recent_groups'], 2)
        self.assertEqual([g['recent'] for g in result['groups']], [True, True, False])
        self.assertNotIn('total_rows', result['groups'][0])
        self.assertEqual(result['unavailable'], [])

    def test_a_missing_table_hides_only_its_source(self):
        def sql(statement):
            if 'realtime_rejected' in statement:
                raise RuntimeError('Table iceberg.silver.realtime_rejected does not exist')
            return []

        result = data_issues.collect(sql, now=NOW)
        self.assertEqual(result['unavailable'], ['iceberg.silver.realtime_rejected'])
        self.assertEqual((result['groups'], result['total_groups'], result['recent_groups']), ([], 0, 0))


class ApiTests(unittest.TestCase):
    def test_route_is_served_and_allowed_by_the_gateway(self):
        app = server.Application.__new__(server.Application)
        app.cached = lambda key, loader, ttl=15: loader()
        app.sql = lambda statement: []
        self.assertEqual(server.Application.data_issues(app)['groups'], [])
        self.assertIn("'/api/data-issues'", (ROOT / 'dashboard/hospital/worker.mjs').read_text(encoding='utf-8'))
        self.assertIn('|data-issues|', (ROOT / 'infra/deploy/nginx/hospital.conf.template').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
