"""Victim choice and outage summary of scripts/gke_node_failure.py (no cluster needed)."""
import pytest

from scripts import gke_node_failure as experiment


def pod(name, node, **labels):
    return {'metadata': {'name': name, 'labels': labels}, 'spec': {'nodeName': node}}


PLACEMENT = [
    pod('hospital-combined-0', 'n1', **{'strimzi.io/broker-role': 'true'}),
    pod('minio-0', 'n1', app='minio'),
    pod('exec-1', 'n1', app='hospital-stream', **{'spark-role': 'executor'}),
    pod('clickhouse-0', 'n1', app='clickhouse'),
    pod('hospital-combined-1', 'n2', **{'strimzi.io/broker-role': 'true'}),
    pod('minio-1', 'n2', app='minio'),
    pod('exec-2', 'n2', app='hospital-stream', **{'spark-role': 'executor'}),
    pod('grafana-abc', 'n2', app='grafana'),
    pod('web-1', 'n2', app='web'),
    pod('hospital-combined-2', 'n3', **{'strimzi.io/broker-role': 'true'}),
    pod('minio-2', 'n3', app='minio'),
    pod('hospital-stream-driver', 'n3', app='hospital-stream', **{'spark-role': 'driver'}),
    pod('exec-3', 'n3', app='hospital-stream', **{'spark-role': 'executor'}),
    pod('minio-3', 'n4', app='minio'),
    pod('stream-generator-x', 'n4', app='stream-generator'),
    {'metadata': {'name': 'pending'}, 'spec': {}},
]


def test_roles_are_grouped_per_node_and_unscheduled_pods_ignored():
    roles = experiment.roles_by_node(PLACEMENT)
    assert set(roles) == {'n1', 'n2', 'n3', 'n4'}
    assert roles['n3']['driver'] and roles['n3']['broker'] and roles['n4']['generator']
    assert not roles['n4']['broker']


def test_victim_has_all_replicated_roles_and_avoids_single_replica_services():
    # n1 and n2 both qualify; n1 hosts ClickHouse (single replica), so n2 wins despite more pods.
    assert experiment.choose_victim(experiment.roles_by_node(PLACEMENT)) == 'n2'


def test_driver_or_generator_nodes_are_never_chosen():
    without_n1_n2 = [p for p in PLACEMENT if p['spec'].get('nodeName') in ('n3', 'n4')]
    with pytest.raises(RuntimeError):
        experiment.choose_victim(experiment.roles_by_node(without_n1_n2))


def test_summary_counts_only_degraded_samples():
    timeline = [
        dict(victim_ready=False, minio_ready=3, brokers_ready=2, kafka_offset_delta=500,
             minio_write_quorum=True, serving_batch=12),
        dict(victim_ready=True, minio_ready=3, brokers_ready=3, kafka_offset_delta=400,
             minio_write_quorum=True, serving_batch=15),
        dict(victim_ready=True, minio_ready=4, brokers_ready=3, kafka_offset_delta=999,
             minio_write_quorum=True, serving_batch=40),
    ]
    summary = experiment.summarize(timeline, before_batch=10)
    assert summary == dict(outage_samples=2, writes_during_outage=900, minio_quorum_lost_samples=0,
                           serving_batches_during_outage=5)
    assert experiment.summarize([], before_batch=3)['serving_batches_during_outage'] == 0
