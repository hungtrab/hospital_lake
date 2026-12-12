"""Overview speed: stale-while-reloading cache, today's counts pruned to one partition."""
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('hospital_api_cache', ROOT/'dashboard/hospital/server.py')
MODULE = importlib.util.module_from_spec(SPEC); SPEC.loader.exec_module(MODULE)


def bare_app():
    app = MODULE.Application.__new__(MODULE.Application)
    app.cache, app.cache_lock = {}, threading.Lock()
    app.refreshing, app.last_visit = set(), 0.0
    return app


class StaleCacheTests(unittest.TestCase):
    def test_expired_value_is_returned_at_once_and_reloaded_in_background(self):
        app = bare_app()
        release, calls = threading.Event(), []
        def load():
            calls.append(1)
            if len(calls) > 1:
                release.wait(5)
            return len(calls)
        self.assertEqual(app.cached('k', load, ttl=0, stale=True), 1)
        started = time.monotonic()
        self.assertEqual(app.cached('k', load, ttl=0, stale=True), 1, 'old value while reloading')
        self.assertEqual(app.cached('k', load, ttl=0, stale=True), 1, 'one reload at a time')
        self.assertLess(time.monotonic() - started, 1)
        release.set()
        for _ in range(50):
            if 'k' not in app.refreshing: break
            time.sleep(0.02)
        self.assertEqual(len(calls), 2)
        self.assertEqual(app.cache['k'][1], 2)

    def test_failed_reload_keeps_the_previous_value(self):
        app = bare_app()
        app.cached('k', lambda: 'old', ttl=0, stale=True)
        def boom(): raise RuntimeError('trino down')
        self.assertEqual(app.cached('k', boom, ttl=0, stale=True), 'old')
        for _ in range(50):
            if 'k' not in app.refreshing: break
            time.sleep(0.02)
        self.assertEqual(app.cache['k'][1], 'old')

    def test_warm_up_thread_does_not_count_as_a_visit(self):
        app = bare_app()
        t = threading.Thread(target=lambda: app.cached('k', lambda: 1), name='cache-warm'); t.start(); t.join()
        self.assertEqual(app.last_visit, 0.0)
        app.cached('k', lambda: 1)
        self.assertGreater(app.last_visit, 0.0)


class TodayCountsTests(unittest.TestCase):
    def test_counts_per_hour_and_totals_from_one_partition(self):
        app, seen = bare_app(), []
        def sql(text):
            seen.append(text)
            if 'realtime_encounters' in text: return [['ICU', 3]]
            # hour, admissions, discharges, labs, abnormal labs, arrivals, outpatients
            return [[0, 1, 0, 2, 1, 4, 3], [1, 2, 1, 0, 0, 5, 2]]
        app.sql = sql
        app.clickhouse = type('C', (), {'rows': lambda self, q: [dict(current_patients=7)]})()
        result = app.overview()
        self.assertEqual(result['state'], dict(current_patients=7))
        self.assertEqual(result['today'], dict(admissions=3, discharges=1, labs=2, abnormal_labs=1, arrivals=9, outpatients=5))
        # One slot per Hanoi hour so far (hour 1 only exists after 01:00 when the test runs).
        self.assertEqual(result['hours'][0], dict(arrivals=4, admissions=1))
        self.assertEqual(len(result['hours']), MODULE.datetime.now(MODULE.LOCAL).hour + 1)
        self.assertEqual(result['departments'], [dict(department='ICU', patients=3)])
        ledger = seen[0]
        self.assertIn("event_time >= TIMESTAMP", ledger)
        self.assertNotIn(MODULE.DAY_SQL, ledger, 'a date expression on event_time scans every partition')

    def test_history_is_bounded_to_fourteen_days(self):
        app, seen = bare_app(), []
        app.sql = lambda text: seen.append(text) or []
        now = datetime.now(timezone.utc)
        app.daily = SimpleNamespace(fast_periods=lambda: [(now - timedelta(days=40), now - timedelta(days=39)),
                                                          (now - timedelta(hours=2), now - timedelta(hours=1))])
        app.history()
        self.assertEqual(seen[0].count('NOT event_time BETWEEN'), 1)   # only the sped-up period of these 14 days
        self.assertIn("event_time >= TIMESTAMP", seen[0])

    def test_history_takes_the_days_batch_has_computed_from_gold(self):
        app = bare_app()
        app.daily = SimpleNamespace(fast_periods=lambda: [])
        live = [['2026-12-14', 5, 4], ['2026-12-13', 7, 6], ['2026-12-12', 0, 0]]
        gold = [['2026-12-12', 1900, 1890], ['2026-12-11', 1800, 1810]]
        app.sql = lambda text: gold if 'department_daily_metrics' in text else live
        self.assertEqual([tuple(day.values()) for day in app.history()],
                         [('2026-12-14', 5, 4), ('2026-12-13', 7, 6), ('2026-12-12', 1900, 1890), ('2026-12-11', 1800, 1810)])

    def test_history_shows_the_live_days_before_the_first_batch_run(self):
        app = bare_app()
        app.daily = SimpleNamespace(fast_periods=lambda: [])
        def sql(text):
            if 'department_daily_metrics' in text: raise RuntimeError('Trino: table does not exist')
            return [['2026-12-14', 5, 4]]
        app.sql = sql
        self.assertEqual(app.history(), [dict(date='2026-12-14', admissions=5, discharges=4)])


class GoldHistoryTests(unittest.TestCase):
    def test_days_per_department_and_layer_from_the_serving_view(self):
        app, seen = bare_app(), []
        def sql(text):
            seen.append(text)
            return [['2025-01-01', 'ICU', 10, None, 'batch'], ['2026-12-05', 'ICU', 4, 3, 'live']]
        app.sql = sql
        result = app.gold_history()
        self.assertEqual(result['rows'], [['2025-01-01', 'ICU', 10, 0, 'batch'], ['2026-12-05', 'ICU', 4, 3, 'live']])
        self.assertIn('iceberg.gold.department_daily_unified', seen[0])
        app.gold_history(); self.assertEqual(len(seen), 1, 'cached between calls')


if __name__ == '__main__':
    unittest.main()
