"""Run the K8s batch pipeline on GKE over a patients x executors grid and record phase timings.

Each cell submits spark/batch/run_pipeline.py through `scripts.k8s batch` with a
unique Bronze batch id (so no cell reuses committed Bronze data), then reads the
driver's `batch_pipeline` JSON line: generation (single-threaded on the driver),
landing upload, Bronze, Silver and Gold seconds, and Spark rows/s over the three
Spark stages. Node counts before/after show whether the autoscaler added nodes
during a cell, which inflates that cell's time.

Usage: HOSPITAL_K8S_TARGET=gke python -m scripts.gke_batch_benchmark --patients 10000 30000 --executors 2 4
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from scripts import gke, k8s
from scripts.grafana_smoke import env_file
from scripts.k8s_tools import ROOT


BATCH_DDL = ('create_bronze_tables.sql', 'create_silver_tables.sql', 'create_gold_tables.sql')


def batch_tables(root=ROOT):
    """Batch-layer Iceberg tables, read from their DDL (realtime/live tables are elsewhere)."""
    names = []
    for name in BATCH_DDL:
        names += re.findall(r'CREATE TABLE IF NOT EXISTS (iceberg\.(?:bronze|silver|gold)\.\w+)',
                            (root/'sql/iceberg'/name).read_text())
    return names


def reset_batch_tables():
    """Benchmark-only: start a cell from empty batch tables; the jobs recreate them."""
    for table in batch_tables():
        k8s.kubectl('exec', 'deployment/trino', '--', 'trino', '--execute', f'DROP TABLE IF EXISTS {table}',
                    capture=True)


def ready_nodes():
    items = json.loads(k8s.kubectl('get', 'nodes', '-o', 'json', capture=True))['items']
    return sum(any(c['type'] == 'Ready' and c['status'] == 'True' for c in n['status']['conditions'])
               for n in items)


def pipeline_report(log_text):
    """The last successful batch_pipeline line printed by the driver."""
    found = None
    for line in log_text.splitlines():
        line = line.strip()
        if line.startswith('{') and '"batch_pipeline"' in line and '"PASS"' in line:
            found = json.loads(line)
    if found is None:
        raise RuntimeError('driver log has no PASS batch_pipeline line')
    return found


def cell(env_file_path, patients, executors, run_tag, reset):
    batch_id = f'bench-{run_tag}-p{patients}-e{executors}'
    if reset:
        reset_batch_tables()
    before = ready_nodes()
    started = time.monotonic()
    subprocess.run([sys.executable, '-m', 'scripts.k8s', 'batch', '--patients', str(patients),
                    '--executors', str(executors), '--batch-id', batch_id, '--env-file', str(env_file_path),
                    '--timeout', str(max(3600, patients // 5))],
                   check=True, env=dict(os.environ, HOSPITAL_K8S_TARGET='gke'))
    wall = round(time.monotonic() - started, 1)
    report = pipeline_report(k8s.kubectl('logs', 'hospital-batch-driver', capture=True))
    keys = ('input_rows', 'executors', 'duration_seconds', 'generate_seconds', 'session_and_landing_seconds',
            'bronze_seconds', 'silver_seconds', 'gold_seconds', 'spark_rows_per_second')
    return dict(patients=patients, requested_executors=executors, batch_id=batch_id, reset_before=reset,
                submit_to_completed_seconds=wall, nodes_before=before, nodes_after=ready_nodes(),
                **{key: report.get(key) for key in keys})


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--env-file', type=Path, default=ROOT/'results/gke/gke.env')
    parser.add_argument('--patients', type=int, nargs='+', default=[10000, 30000])
    parser.add_argument('--executors', type=int, nargs='+', default=[2, 4])
    parser.add_argument('--output', type=Path, default=ROOT/'results/gke/batch-benchmark.json')
    parser.add_argument('--reset-batch-tables', action='store_true',
                        help='drop batch Bronze/Silver/Gold tables before each cell so every cell processes '
                             'only its own data (realtime/live tables are untouched); benchmark use only')
    args = parser.parse_args()
    if k8s.TARGET != 'gke':
        parser.error('run with HOSPITAL_K8S_TARGET=gke')
    if any(p < 100 or p > 1_000_000 for p in args.patients) or any(e < 1 or e > 8 for e in args.executors):
        parser.error('patients must be 100..1000000 and executors 1..8')
    k8s.GKE = gke.GkeConfig.from_settings({**env_file(ROOT/'.env.example'), **env_file(args.env_file)})
    run_tag = time.strftime('%m%d%H%M', time.gmtime())
    rows = []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for patients in args.patients:
        for executors in args.executors:
            row = cell(args.env_file, patients, executors, run_tag, args.reset_batch_tables)
            rows.append(row)
            print(json.dumps(row), flush=True)
            args.output.write_text(json.dumps(dict(status='RUNNING', cells=rows), indent=2) + '\n')
    args.output.write_text(json.dumps(dict(status='DONE', machine=k8s.GKE.machine, cells=rows), indent=2) + '\n')
    print(f'evidence: {args.output}', flush=True)


if __name__ == '__main__':
    main()
