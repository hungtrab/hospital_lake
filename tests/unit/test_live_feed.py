"""Happening-now page: newest events from MongoDB (or the Silver ledger) and the path of one event."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import unittest

from dashboard.hospital import live_feed

ROOT = Path(__file__).resolve().parents[2]
T = datetime(2026, 12, 11, 7, 30, tzinfo=timezone.utc)


class Cursor(list):
    def sort(self, keys):
        for key, direction in reversed(keys):
            super().sort(key=lambda d: d.get(key), reverse=direction < 0)
        return self

    def limit(self, n):
        return Cursor(self[:n])

    def max_time_ms(self, _):
        return self


class Events:
    def __init__(self, docs):
        self.docs = docs

    def _match(self, doc, query):
        for key, want in query.items():
            if isinstance(want, dict) and '$in' in want:
                if doc.get(key) not in want['$in']:
                    return False
            elif doc.get(key) != want:
                return False
        return True

    def find(self, query, projection=None):
        return Cursor(d for d in self.docs if self._match(d, query))

    def find_one(self, query):
        return next((d for d in self.docs if self._match(d, query)), None)


def doc(event_id, kind, minutes, **extra):
    return dict(_id=event_id, event_type=kind, event_time=T + timedelta(minutes=minutes), patient_id='P-1',
                encounter_id='E-1', department='CARDIOLOGY', stored_at=T + timedelta(minutes=minutes, seconds=12),
                kafka=dict(topic='hospital.events', partition=2, offset=81233), **extra)


DOCS = [doc('A', 'ADMISSION', 0, payload=dict(encounter_type='inpatient')),
        doc('L', 'LAB_RESULT', 30, is_abnormal=True,
            payload=dict(test_name='Glucose', result_value=8.5, unit='mmol/L', secret='not shown')),
        doc('D', 'DISCHARGE', 60 * 30, payload={})]


class FeedTests(unittest.TestCase):
    def test_newest_first_with_details_names_and_stay(self):
        items = live_feed.from_mongo(Events(DOCS), {})
        self.assertEqual([i['event_id'] for i in items], ['D', 'L', 'A'])
        self.assertEqual(items[0]['details']['stay_hours'], 30.0)
        self.assertEqual(items[1]['details'], dict(test_name='Glucose', result_value=8.5, unit='mmol/L'))
        self.assertTrue(items[1]['is_abnormal'])
        self.assertTrue(items[0]['name'])
        self.assertEqual(items[0]['event_time'], '2026-12-12T13:30:00Z')

    def test_feed_sorts_by_the_indexed_column_only(self):
        # Sorting by (event_time, _id) has no index and reads the whole collection on every refresh.
        asked = []

        class Spy(Cursor):
            def sort(self, keys):
                asked.append(keys)
                return Spy(super().sort(keys))

            def limit(self, n):
                return Spy(self[:n])

        class Store(Events):
            def find(self, query, projection=None):
                return Spy(super().find(query, projection))

        same_time = [doc('B', 'ADMISSION', 5), doc('C', 'ADMISSION', 5), doc('A', 'ADMISSION', 5)]
        items = live_feed.from_mongo(Store(same_time), {})
        self.assertEqual(asked, [[('event_time', -1)]])
        self.assertEqual([i['event_id'] for i in items], ['C', 'B', 'A'])

    def test_filters_are_validated_and_applied(self):
        self.assertEqual([i['event_id'] for i in live_feed.from_mongo(Events(DOCS), {'type': 'LAB_RESULT'})], ['L'])
        with self.assertRaises(ValueError):
            live_feed.from_mongo(Events(DOCS), {'type': "X' OR 1=1"})
        with self.assertRaises(ValueError):
            live_feed.from_trino(lambda sql: [], {'department': 'NOPE'})

    def test_trino_fallback_reads_the_silver_ledger(self):
        seen = []
        rows = live_feed.from_trino(lambda sql: seen.append(sql) or [
            ['L', 'LAB_RESULT', '2026-12-11T08:00:00.000Z', 'P-1', 'E-1', 'CARDIOLOGY', True]], {'type': 'LAB_RESULT'})
        self.assertIn('iceberg.silver.realtime_events', seen[0])
        self.assertIn("event_type = 'LAB_RESULT'", seen[0])
        self.assertEqual(rows[0]['details'], {})


class RateTests(unittest.TestCase):
    def test_events_per_full_minute_with_empty_minutes(self):
        seen = []

        class Store:
            def aggregate(self, pipeline, maxTimeMS):
                seen.append(pipeline)
                return [{'_id': '2026-12-11T07:58', 'n': 12}, {'_id': '2026-12-11T07:59', 'n': 30}]

            def find_one(self, query, fields, sort):
                seen.append(sort)
                return {'event_time': T + timedelta(minutes=30, seconds=5)}

        items = live_feed.rate(Store(), minutes=3, now=T + timedelta(minutes=30, seconds=40))
        self.assertEqual([i['events'] for i in items], [0, 12, 30])
        self.assertEqual(items[-1]['minute'], '2026-12-11T07:59:00Z')
        self.assertEqual(seen[0], [('event_time', -1)], 'newest stored event')
        window = seen[1][0]['$match']['event_time']
        self.assertEqual((window['$gte'], window['$lt']), (T + timedelta(minutes=27), T + timedelta(minutes=30)))

    def test_minutes_the_stream_has_not_finished_are_left_out(self):
        seen = []

        class Store:
            def aggregate(self, pipeline, maxTimeMS):
                seen.append(pipeline)
                return []

            def find_one(self, query, fields, sort):
                # The newest stored event is from 07:57; 07:57 and later are still being written.
                return {'event_time': T + timedelta(minutes=27, seconds=50)}

        items = live_feed.rate(Store(), minutes=3, now=T + timedelta(minutes=30, seconds=40))
        self.assertEqual(items[-1]['minute'], '2026-12-11T07:56:00Z')
        self.assertEqual(seen[0][0]['$match']['event_time']['$lt'], T + timedelta(minutes=27))


class TraceTests(unittest.TestCase):
    def test_every_layer_of_one_event(self):
        class ClickHouse:
            def rows(self, sql):
                return [{'published_at': '2026-12-11 08:00:20.000000'}]

        def sql(statement):
            if 'bronze.stream_events_raw' in statement:
                self.assertIn('_kafka_partition = 2 AND _kafka_offset = 81233', statement)
                return [['2026-12-11T08:00:01.000Z', '2026-12-11T08:00:09.000Z']]
            return [[1]]

        result = live_feed.trace('L', mongo=Events(DOCS), sql=sql, clickhouse=ClickHouse())
        steps = {s['key']: s for s in result['steps']}
        self.assertEqual(list(steps), ['event', 'kafka', 'bronze', 'silver', 'mongo', 'dashboard'])
        self.assertTrue(all(s['done'] for s in steps.values()))
        self.assertEqual(steps['kafka']['offset'], 81233)
        self.assertEqual(steps['bronze']['after_seconds'], 9.0)
        self.assertEqual(steps['mongo']['after_seconds'], 12.0)
        self.assertEqual(steps['dashboard']['after_seconds'], 20.0)

    def test_unavailable_layers_are_unknown_not_errors(self):
        class Down:
            def rows(self, sql):
                raise ConnectionError('down')

        def sql(statement):
            raise ConnectionError('trino down')

        steps = {s['key']: s for s in live_feed.trace('L', mongo=Events(DOCS), sql=sql, clickhouse=Down())['steps']}
        self.assertTrue(steps['bronze']['unknown'] and steps['silver']['unknown'])
        self.assertFalse(steps['dashboard']['done'])
        self.assertTrue(steps['mongo']['done'])

    def test_ids_are_validated(self):
        for bad in ('', "x'; DROP", 'a' * 121):
            with self.assertRaises(ValueError):
                live_feed.trace(bad, mongo=Events(DOCS), sql=None, clickhouse=None)
        with self.assertRaises(ValueError):
            live_feed.trace('missing', mongo=Events(DOCS), sql=None, clickhouse=None)


class GatewayTests(unittest.TestCase):
    def test_new_paths_are_allowed_in_both_gateways(self):
        worker = (ROOT / 'dashboard/hospital/worker.mjs').read_text(encoding='utf-8')
        nginx = (ROOT / 'infra/deploy/nginx/hospital.conf.template').read_text(encoding='utf-8')
        for path in ('live-feed', 'event-trace', 'event-rate', 'gold-history'):
            self.assertIn(f"'/api/{path}'", worker)
            self.assertIn(f'|{path}|', nginx)


if __name__ == '__main__':
    unittest.main()
