"""Lose a whole GKE machine under load and check what the distributed stack keeps doing.

kind can only kill processes on one host. Here the victim is a real VM that runs
at least one Kafka broker, one MinIO drive and one Spark executor (never the
stream driver or the load generator). The script deletes that VM, which the
node pool's managed instance group then recreates, and records:

* during the outage: Kafka offsets still advance (producer acks=all with
  min.insync.replicas=2), MinIO still reports write quorum, the stream still
  commits micro-batches;
* afterwards: the node rejoins, every pod is Ready again, every event written
  since the start is in Bronze exactly once, and the Silver census (Trino)
  equals the ClickHouse serving census.

Usage: HOSPITAL_K8S_TARGET=gke python -m scripts.gke_node_failure --env-file results/gke/gke.env
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from scripts import gke, k8s
from scripts.grafana_smoke import env_file
from scripts.k8s_tools import ROOT
from scripts.stream_gate import check_coverage, coverage_sql

BROKER_LABEL = 'strimzi.io/cluster=hospital,strimzi.io/broker-role=true'
EXECUTOR_LABEL = 'app=hospital-stream,spark-role=executor'
# Still single-replica (documented limitation): losing their node is a known outage,
# not a test of the replicated layers, so the victim avoids them when it can.
SINGLE_REPLICA = ('clickhouse-', 'iceberg-rest-', 'trino-')


def pods(selector=None):
    args = ['get', 'pods', '-o', 'json'] + (['-l', selector] if selector else [])
    return json.loads(k8s.kubectl(*args, capture=True))['items']


def ready(pod):
    return (not pod['metadata'].get('deletionTimestamp') and pod['status'].get('phase') == 'Running'
            and any(c['type'] == 'Ready' and c['status'] == 'True' for c in pod['status'].get('conditions', [])))


def nodes_ready():
    items = json.loads(k8s.kubectl('get', 'nodes', '-o', 'json', capture=True))['items']
    return {n['metadata']['name']: any(c['type'] == 'Ready' and c['status'] == 'True'
                                       for c in n['status']['conditions']) for n in items}


def offsets():
    """High watermarks of hospital.events from any reachable broker."""
    for pod in sorted(pods(BROKER_LABEL), key=lambda p: p['metadata']['name']):
        if not ready(pod):
            continue
        try:
            output = k8s.kubectl('exec', pod['metadata']['name'], '-c', 'kafka', '--',
                                 '/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'localhost:9092',
                                 '--topic', 'hospital.events', capture=True)
        except subprocess.CalledProcessError:
            continue
        found = {int(part): int(offset) for _, part, offset in
                 (line.split(':') for line in output.splitlines() if line.startswith('hospital.events:'))}
        if found:
            return found
    raise RuntimeError('no Kafka broker answered')


def serving_batch():
    path = f'/api/v1/namespaces/{k8s.NAMESPACE}/services/stream:p8090/proxy/progress'
    try:
        progress = json.loads(k8s.kubectl('get', '--raw=' + path, capture=True)).get('hospital_serving', {})
    except subprocess.CalledProcessError:
        return -1  # driver HTTP server not answering at this instant
    return progress.get('batchId', -1)


def minio_write_quorum():
    path = f'/api/v1/namespaces/{k8s.NAMESPACE}/services/minio:p9000/proxy/minio/health/cluster'
    try:
        k8s.kubectl('get', '--raw=' + path, capture=True)
        return True
    except subprocess.CalledProcessError:
        return False


def roles_by_node(items):
    roles = {}
    for pod in items:
        node = pod['spec'].get('nodeName')
        if not node:
            continue
        labels = pod['metadata'].get('labels', {})
        entry = roles.setdefault(node, dict(broker=False, minio=False, executor=False, driver=False,
                                            generator=False, pods=[]))
        entry['pods'].append(pod['metadata']['name'])
        entry['broker'] |= labels.get('strimzi.io/broker-role') == 'true'
        entry['minio'] |= labels.get('app') == 'minio'
        entry['executor'] |= labels.get('app') == 'hospital-stream' and labels.get('spark-role') == 'executor'
        entry['driver'] |= labels.get('app') == 'hospital-stream' and labels.get('spark-role') == 'driver'
        entry['generator'] |= labels.get('app') == 'stream-generator'
    return roles


def choose_victim(roles):
    """A node with a broker, a MinIO drive and an executor, but not the driver or generator.

    Among candidates, prefer no single-replica service, then the fewest pods.
    """
    candidates = sorted((sum(p.startswith(SINGLE_REPLICA) for p in r['pods']), len(r['pods']), node)
                        for node, r in roles.items()
                        if r['broker'] and r['minio'] and r['executor'] and not r['driver'] and not r['generator'])
    if not candidates:
        raise RuntimeError('no node runs a broker, a MinIO drive and an executor without the driver/generator: '
                           + json.dumps({n: r['pods'] for n, r in roles.items()}))
    return candidates[0][2]


def workload(env_file_path, *args):
    subprocess.run([sys.executable, '-m', 'scripts.k8s', *args, '--env-file', str(env_file_path)], check=True,
                   env=dict(os.environ, HOSPITAL_K8S_TARGET='gke'))


def stream_state():
    app = json.loads(k8s.kubectl('get', 'sparkapplication', 'hospital-stream', '-o', 'json', capture=True))
    return app.get('status', {}).get('applicationState', {}).get('state')


def trino(sql):
    return k8s.kubectl('exec', 'deployment/trino', '--', 'trino', '--output-format', 'TSV', '--execute', sql,
                       capture=True)


def census():
    historical = trino("""SELECT count(DISTINCT patient_id),
        count(DISTINCT CASE WHEN department='ICU' THEN patient_id END)
        FROM iceberg.silver.realtime_encounters WHERE seen_admission AND event_type <> 'DISCHARGE'""")
    live = k8s.kubectl('exec', 'clickhouse-0', '--', 'sh', '-c',
                       'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" '
                       '--query "SELECT current_patients,icu_occupancy FROM hospital.realtime_hospital_state"',
                       capture=True)
    return historical.split(), live.split()


def summarize(timeline, before_batch):
    degraded = [s for s in timeline if not s['victim_ready'] or s['minio_ready'] < 4 or s['brokers_ready'] < 3]
    return dict(outage_samples=len(degraded),
                writes_during_outage=sum(s['kafka_offset_delta'] for s in degraded),
                minio_quorum_lost_samples=sum(not s['minio_write_quorum'] for s in degraded),
                serving_batches_during_outage=max([s['serving_batch'] for s in degraded] + [before_batch])
                - before_batch)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--env-file', type=Path, default=ROOT/'results/gke/gke.env')
    parser.add_argument('--rate', type=int, default=50, help='load generator events/s during the experiment')
    parser.add_argument('--outage-seconds', type=int, default=180,
                        help='observe the degraded cluster at least this long before waiting for recovery')
    parser.add_argument('--output', type=Path, default=ROOT/'results/gke/node-failure.json')
    args = parser.parse_args()
    if k8s.TARGET != 'gke':
        parser.error('run with HOSPITAL_K8S_TARGET=gke')
    if not 1 <= args.rate <= 2000 or args.outage_seconds < 60:
        parser.error('rate must be 1..2000 and outage-seconds at least 60')
    settings = {**env_file(ROOT/'.env.example'), **env_file(args.env_file)}
    cfg = gke.GkeConfig.from_settings(settings)
    k8s.GKE = cfg
    if stream_state() != 'RUNNING':
        raise RuntimeError('start the stream first: make gke-stream')
    if int(k8s.kubectl('get', 'deployment/stream-generator', '-o', 'jsonpath={.spec.replicas}', capture=True)):
        raise RuntimeError('stop the load generator before the controlled experiment')

    report = dict(rate=args.rate, nodes_before=nodes_ready())
    start = offsets()
    report['start'] = start
    timeline = []
    try:
        workload(args.env_file, 'produce', '--rate', str(args.rate))
        deadline = time.monotonic() + 120
        while sum(offsets().values()) <= sum(start.values()) + args.rate:
            if time.monotonic() > deadline:
                raise TimeoutError('load generator did not start writing')
            time.sleep(5)
        roles = roles_by_node(pods())
        victim = choose_victim(roles)
        report.update(victim=victim, victim_roles={k: v for k, v in roles[victim].items()})
        print(f'victim {victim}: {roles[victim]["pods"]}', flush=True)
        before_batch = serving_batch()
        previous = sum(offsets().values())
        failed_at = time.monotonic()
        k8s.run([cfg.gcloud, 'compute', 'instances', 'delete', victim, '--zone', cfg.zone,
                 '--project', cfg.project, '--quiet'])
        report['delete_seconds'] = round(time.monotonic() - failed_at, 1)
        while True:
            elapsed = round(time.monotonic() - failed_at, 1)
            state = nodes_ready()
            current = sum(offsets().values())
            sample = dict(t=elapsed, victim_ready=state.get(victim, False), ready_nodes=sum(state.values()),
                          kafka_offset_delta=current - previous, serving_batch=serving_batch(),
                          minio_write_quorum=minio_write_quorum(),
                          minio_ready=sum(ready(p) for p in pods('app=minio')),
                          brokers_ready=sum(ready(p) for p in pods(BROKER_LABEL)),
                          executors_ready=sum(ready(p) for p in pods(EXECUTOR_LABEL)))
            timeline.append(sample)
            print(json.dumps(sample), flush=True)
            previous = current
            healed = (sample['victim_ready'] and sample['minio_ready'] == 4 and sample['brokers_ready'] == 3
                      and sample['executors_ready'] >= 2)
            if elapsed >= args.outage_seconds and healed:
                report['recovered_seconds'] = elapsed
                break
            if elapsed > 1800:
                raise TimeoutError('cluster did not heal within 30 minutes')
            time.sleep(10)
        report.update(timeline=timeline, **summarize(timeline, before_batch))
    finally:
        workload(args.env_file, 'stop-producer')
        if timeline and 'timeline' not in report:
            report['timeline'] = timeline
    end = offsets()
    # The website simulator also writes to hospital.events: check exactly the
    # [start, end) window of the experiment.
    sql = coverage_sql('iceberg', 'hospital.events', start, end)
    errors = ['not checked']
    for _ in range(96):  # up to 8 minutes for the stream to drain the backlog
        out = trino(sql)
        coverage = {int(row[0]): tuple(map(int, row[1:])) for row in
                    (line.split('\t') for line in out.splitlines() if line)}
        errors = check_coverage(start, end, coverage)
        if not errors:
            break
        time.sleep(5)
    report.update(end=end, coverage_errors=errors)
    for _ in range(12):  # the website simulator keeps writing; wait for both views to agree
        historical, live = census()
        if historical == live:
            break
        time.sleep(10)
    report.update(census_silver=historical, census_clickhouse=live, nodes_after=nodes_ready())
    checks = dict(
        kafka_accepted_writes_during_outage=report.get('writes_during_outage', 0) > 0,
        minio_kept_write_quorum=report.get('minio_quorum_lost_samples', 1) == 0,
        stream_progressed_during_outage=report.get('serving_batches_during_outage', 0) > 0,
        node_and_pods_recovered='recovered_seconds' in report,
        every_event_once_in_bronze=not errors,
        silver_matches_clickhouse=historical == live and len(live) == 2)
    report['checks'] = checks
    report['status'] = 'PASS' if all(checks.values()) else 'FAIL'
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(dict(status=report['status'], checks=checks, victim=report.get('victim'),
                          recovered_seconds=report.get('recovered_seconds'),
                          writes_during_outage=report.get('writes_during_outage'))), flush=True)
    if report['status'] != 'PASS':
        raise SystemExit(f'node failure experiment failed; evidence {args.output}')


if __name__ == '__main__':
    main()
