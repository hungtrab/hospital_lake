"""GKE manifest rendering (scripts/gke.py) on the real repository manifests; no cloud calls."""
from pathlib import Path

import pytest
import yaml

from scripts import gke

ROOT = Path(__file__).resolve().parents[2]
SETTINGS = {'GKE_PROJECT': 'hospital-lake-test', 'GKE_WEB_HOST': '1-2-3-4.sslip.io', 'GCLOUD': '/opt/sdk/bin/gcloud'}


def docs(relative):
    return [doc for doc in yaml.safe_load_all((ROOT/relative).read_text()) if doc]


def by_kind(documents, kind):
    return [doc for doc in documents if doc['kind'] == kind]


def test_config_defaults_and_validation():
    cfg = gke.GkeConfig.from_settings(SETTINGS)
    assert (cfg.zone, cfg.nodes, cfg.max_nodes, cfg.machine) == ('asia-southeast1-a', 4, 6, 'e2-standard-2')
    assert cfg.registry == 'asia-southeast1-docker.pkg.dev/hospital-lake-test/hospital-lake'
    assert cfg.context == 'gke_hospital-lake-test_asia-southeast1-a_hospital-lake-gke'
    for bad in ({'GKE_PROJECT': ''}, {'GKE_NODES': '3'}, {'GKE_MAX_NODES': '2'},
                {'GKE_CLUSTER': 'prod'}, {'GKE_ZONE': 'asia'}, {'GKE_WEB_HOST': 'x/../y'}):
        with pytest.raises(ValueError):
            gke.GkeConfig.from_settings({**SETTINGS, **bad})


def test_create_command_is_bounded_and_avoids_ssd_quota():
    command = [str(part) for part in gke.create_command(gke.GkeConfig.from_settings(SETTINGS))]
    assert command[command.index('--min-nodes') + 1] == '4'
    assert command[command.index('--max-nodes') + 1] == '6'
    assert command[command.index('--disk-type') + 1] == 'pd-standard'
    assert command[command.index('--maintenance-window-recurrence') + 1] == 'FREQ=DAILY'


def test_only_project_images_move_to_the_registry():
    cfg = gke.GkeConfig.from_settings(SETTINGS)
    rendered = gke.render_images(cfg, docs('infra/k8s/kafka/producer.yaml') + docs('infra/k8s/trino/platform.yaml'))
    images = [c['image'] for d in rendered if d['kind'] == 'Deployment'
              for c in d['spec']['template']['spec']['containers']]
    assert f'{cfg.registry}/spark:completion' in images
    assert 'trinodb/trino:483' in images
    policies = {c['image']: c['imagePullPolicy'] for d in rendered if d['kind'] == 'Deployment'
                for c in d['spec']['template']['spec']['containers']}
    assert policies[f'{cfg.registry}/spark:completion'] == 'Always'
    assert policies['trinodb/trino:483'] == 'IfNotPresent'


def test_distributed_kafka_spreads_three_brokers_with_quorum_writes():
    original = docs('infra/k8s/kafka/platform.yaml')
    rendered = gke.distributed_kafka(original)
    pool, = by_kind(rendered, 'KafkaNodePool')
    assert pool['spec']['replicas'] == 3
    term, = pool['spec']['template']['pod']['affinity']['podAntiAffinity'][
        'requiredDuringSchedulingIgnoredDuringExecution']
    assert term['topologyKey'] == 'kubernetes.io/hostname'
    assert term['labelSelector']['matchLabels']['strimzi.io/pool-name'] == pool['metadata']['name']
    config = by_kind(rendered, 'Kafka')[0]['spec']['kafka']['config']
    assert config['default.replication.factor'] == 3 and config['min.insync.replicas'] == 2
    assert config['offsets.topic.replication.factor'] == 3
    assert {t['spec']['replicas'] for t in by_kind(rendered, 'KafkaTopic')} == {3}
    assert by_kind(original, 'KafkaNodePool')[0]['spec']['replicas'] == 1  # input untouched


def test_spark_application_needs_no_node_local_volume():
    spec = yaml.safe_load((ROOT/'infra/k8s/spark/hospital-stream.yaml').read_text())['spec']
    rendered = gke.spark_application(spec)
    assert 'volumes' not in rendered
    assert all('volumeMounts' not in rendered[role] for role in ('driver', 'executor'))
    assert (rendered['driver']['coreRequest'], rendered['executor']['coreRequest']) == ('250m', '500m')
    assert rendered['imagePullPolicy'] == 'Always'
    assert rendered['executor']['instances'] == spec['executor']['instances']
    assert 'volumes' in spec  # input untouched


def test_minio_manifest_is_four_way_erasure_set_on_separate_nodes():
    documents = docs('infra/k8s/gke/minio-distributed.yaml')
    statefulset, = by_kind(documents, 'StatefulSet')
    assert statefulset['spec']['replicas'] == 4
    assert statefulset['spec']['podManagementPolicy'] == 'Parallel'
    args = statefulset['spec']['template']['spec']['containers'][0]['args']
    assert 'http://minio-{0...3}.minio-hl.hospital-lake.svc.cluster.local/data' in args
    affinity = statefulset['spec']['template']['spec']['affinity']['podAntiAffinity']
    assert affinity['requiredDuringSchedulingIgnoredDuringExecution'][0]['topologyKey'] == 'kubernetes.io/hostname'
    assert {s['metadata']['name'] for s in by_kind(documents, 'Service')} == {'minio', 'minio-hl'}
    assert by_kind(documents, 'PodDisruptionBudget')[0]['spec']['maxUnavailable'] == 1


def test_web_manifest_fills_host_and_keeps_secrets_out():
    cfg = gke.GkeConfig.from_settings(SETTINGS)
    text = gke.web_manifest(cfg, (ROOT/'infra/k8s/gke/web.yaml').read_text())
    documents = [doc for doc in yaml.safe_load_all(text) if doc]
    assert by_kind(documents, 'ManagedCertificate')[0]['spec']['domains'] == ['1-2-3-4.sslip.io']
    ingress, = by_kind(documents, 'Ingress')
    assert ingress['metadata']['annotations']['kubernetes.io/ingress.global-static-ip-name'] == 'hospital-lake-web'
    assert 'WEB_HOST' not in text and 'WEB_IP_NAME' not in text
    for deployment in by_kind(documents, 'Deployment'):
        for env in deployment['spec']['template']['spec']['containers'][0].get('env', []):
            if 'TOKEN' in env['name'] or 'PASSWORD' in env['name']:
                assert 'valueFrom' in env and 'value' not in env, env['name']
    jobs = {c['metadata']['name']: c['spec'] for c in by_kind(documents, 'CronJob')}
    assert set(jobs) == {'live-daily-gold', 'iceberg-maintenance'}
    assert all(spec['concurrencyPolicy'] == 'Forbid' for spec in jobs.values())
    maintenance = jobs['iceberg-maintenance']['jobTemplate']['spec']['template']['spec']['containers'][0]['command']
    assert 'spark/batch/iceberg_maintenance.py' in maintenance and '--remove-orphans' not in maintenance
    with pytest.raises(ValueError):
        gke.web_manifest(gke.GkeConfig.from_settings({**SETTINGS, 'GKE_WEB_HOST': ''}), text)


def test_grafana_served_under_subpath():
    rendered = gke.grafana_subpath(docs('infra/k8s/grafana/platform.yaml'), '1-2-3-4.sslip.io')
    deployment, = [d for d in rendered if d['kind'] == 'Deployment']
    env = {e['name']: e.get('value') for e in deployment['spec']['template']['spec']['containers'][0]['env']}
    assert env['GF_SERVER_ROOT_URL'] == 'https://1-2-3-4.sslip.io/grafana/'
    assert env['GF_SERVER_SERVE_FROM_SUB_PATH'] == 'true'


def test_htpasswd_rejects_weak_input():
    line = gke.htpasswd('admin', 'long-enough-pass')
    assert line.startswith('admin:$apr1$') and line.endswith('\n')
    for user, password in (('ad min', 'long-enough-pass'), ('admin', 'short')):
        with pytest.raises(ValueError):
            gke.htpasswd(user, password)
