"""Run the historical recomputation periodically; failed jobs remain visible and retry.

Every LIVE_MAINTENANCE_EVERY successful Gold runs (default 6, i.e. about every
6 hours at the default interval) it also runs spark/batch/iceberg_maintenance.py
so expired snapshots stop growing the warehouse. 0 disables maintenance.
"""
import logging
import os
import subprocess
import time

PACKAGES = ('org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.0,'
            'org.apache.iceberg:iceberg-aws-bundle:1.9.0')


def spark_submit(script, *args):
    return ['/opt/spark/bin/spark-submit', '--driver-memory', '1g', '--conf',
            'spark.jars.ivy=/opt/ivy', '--packages', PACKAGES, script, *args]


def maintenance_args(environ):
    return ['--retention-hours', environ.get('ICEBERG_RETENTION_HOURS', '24'),
            '--retain-last', environ.get('ICEBERG_RETAIN_LAST', '5'),
            '--orphan-hours', environ.get('ICEBERG_ORPHAN_HOURS', '72')]


def run_maintenance(command, timeout):
    """Bounded so a slow first pass over a large warehouse cannot hold up Gold runs."""
    try:
        return subprocess.run(command, timeout=timeout).returncode
    except subprocess.TimeoutExpired:
        logging.error('job=iceberg_maintenance timeout_seconds=%d', timeout)
        return None


def maintenance_due(successful_runs, every):
    return every > 0 and successful_runs > 0 and successful_runs % every == 0


def main():
    logging.basicConfig(level=logging.INFO)
    interval = int(os.environ.get('LIVE_BATCH_INTERVAL', '3600'))
    every = int(os.environ.get('LIVE_MAINTENANCE_EVERY', '6'))
    timeout = int(os.environ.get('LIVE_MAINTENANCE_TIMEOUT', '2700'))
    if interval < 60:
        raise ValueError('LIVE_BATCH_INTERVAL must be at least 60 seconds')
    if every < 0:
        raise ValueError('LIVE_MAINTENANCE_EVERY must be 0 (off) or positive')
    if timeout < 60:
        raise ValueError('LIVE_MAINTENANCE_TIMEOUT must be at least 60 seconds')
    time.sleep(90)
    successful_runs = 0
    while True:
        result = subprocess.run(spark_submit('spark/batch/live_daily_gold.py'))
        logging.info('job=live_daily_gold exit_code=%d', result.returncode)
        if result.returncode == 0:
            successful_runs += 1
            if maintenance_due(successful_runs, every):
                code = run_maintenance(spark_submit('spark/batch/iceberg_maintenance.py',
                                                    *maintenance_args(os.environ)), timeout)
                if code is not None:
                    logging.info('job=iceberg_maintenance exit_code=%d', code)
        time.sleep(interval if result.returncode == 0 else 60)


if __name__ == '__main__':
    main()
