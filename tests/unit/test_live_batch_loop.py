"""Scheduling of Iceberg maintenance inside the live batch loop (no Spark)."""
from scripts import live_batch_loop as loop


def test_maintenance_runs_every_n_successful_gold_runs():
    assert [n for n in range(1, 19) if loop.maintenance_due(n, 6)] == [6, 12, 18]
    assert not loop.maintenance_due(0, 6)


def test_zero_disables_maintenance():
    assert not any(loop.maintenance_due(n, 0) for n in range(1, 50))


def test_commands_use_pinned_iceberg_jars_and_env_retention():
    gold = loop.spark_submit('spark/batch/live_daily_gold.py')
    assert gold[-1] == 'spark/batch/live_daily_gold.py'
    assert 'spark.jars.ivy=/opt/ivy' in gold
    args = loop.maintenance_args({'ICEBERG_RETENTION_HOURS': '48', 'ICEBERG_ORPHAN_HOURS': '96'})
    assert args == ['--retention-hours', '48', '--retain-last', '5', '--orphan-hours', '96']
    command = loop.spark_submit('spark/batch/iceberg_maintenance.py', *args)
    assert command[-7:] == ['spark/batch/iceberg_maintenance.py', *args]


def test_slow_maintenance_is_cut_off_and_reported_as_none():
    assert loop.run_maintenance(['sleep', '5'], 0.2) is None
    assert loop.run_maintenance(['true'], 5) == 0
