"""Driver-log parsing of scripts/gke_batch_benchmark.py (no cluster needed)."""
import json

import pytest

from scripts.gke_batch_benchmark import batch_tables, pipeline_report


def test_last_pass_line_wins_and_noise_is_ignored():
    first = dict(job='batch_pipeline', status='PASS', input_rows=1, bronze_seconds=1.0)
    last = dict(job='batch_pipeline', status='PASS', input_rows=357913, bronze_seconds=40.5)
    log = '\n'.join(['WARN spark stuff', json.dumps(dict(job='batch_pipeline', phase='landing')),
                     json.dumps(first), '{"job": "bronze_to_silver", "status": "PASS"}', json.dumps(last)])
    assert pipeline_report(log) == last


def test_missing_pass_line_fails_loudly():
    with pytest.raises(RuntimeError):
        pipeline_report('Traceback (most recent call last):\n  ...\n')


def test_reset_targets_only_batch_tables():
    tables = batch_tables()
    assert 'iceberg.bronze.encounters_raw' in tables and 'iceberg.silver.encounters' in tables
    assert 'iceberg.gold.department_daily_metrics' in tables
    assert not [t for t in tables if 'realtime' in t or 'stream' in t or '.live_' in t]
    assert len(tables) == len(set(tables)) == 17
