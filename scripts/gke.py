"""Google Kubernetes Engine target for scripts.k8s (HOSPITAL_K8S_TARGET=gke).

kind stays the default development target. On GKE the same manifests run on
several real machines, so this module adds what a single host never needed:

* cluster lifecycle with gcloud (create / pause / resume / delete);
* pushing the locally built hospital-lake/* images to Artifact Registry;
* the distributed profile: 4-node erasure-coded MinIO, 3 Kafka brokers with
  replication factor 3 / min ISR 2, pods spread across nodes;
* Spark pods without the single-node ReadWriteOnce volume: checkpoints and the
  batch landing zone live in MinIO through S3A instead.

The kubeconfig and docker login are written under results/gke, never into the
user's ~/.kube or ~/.docker.
"""
from __future__ import annotations

import copy
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

LOCAL_PREFIX = 'hospital-lake/'
WEB_IMAGES = ['hospital-lake/api:live', 'hospital-lake/web:gke']
CHECKPOINT_URI = 's3a://warehouse/_checkpoints/realtime'
LANDING_URI = 's3a://warehouse/_landing'
SPREAD_KEY = 'kubernetes.io/hostname'


@dataclass(frozen=True)
class GkeConfig:
    project: str
    zone: str = 'asia-southeast1-a'
    cluster: str = 'hospital-lake-gke'
    machine: str = 'e2-standard-2'
    nodes: int = 4
    max_nodes: int = 6
    gcloud: str = 'gcloud'
    web_host: str = ''
    web_ip_name: str = 'hospital-lake-web'

    @classmethod
    def from_settings(cls, settings):
        project = settings.get('GKE_PROJECT', '')
        if not re.fullmatch(r'[a-z][a-z0-9-]{4,28}[a-z0-9]', project):
            raise ValueError('set GKE_PROJECT to your Google Cloud project id')
        zone = settings.get('GKE_ZONE') or cls.zone
        if not re.fullmatch(r'[a-z]+-[a-z]+[0-9]-[a-z]', zone):
            raise ValueError(f'GKE_ZONE {zone!r} is not a zone such as asia-southeast1-a')
        cluster = settings.get('GKE_CLUSTER') or cls.cluster
        if not re.fullmatch(r'hospital-lake-[a-z0-9-]{1,24}', cluster):
            raise ValueError('GKE_CLUSTER must be a hospital-lake-* name')
        nodes = int(settings.get('GKE_NODES') or cls.nodes)
        max_nodes = int(settings.get('GKE_MAX_NODES') or cls.max_nodes)
        if nodes < 4 or max_nodes < nodes:
            raise ValueError('distributed MinIO needs GKE_NODES >= 4 and GKE_MAX_NODES >= GKE_NODES')
        gcloud = settings.get('GCLOUD') or shutil.which('gcloud') or str(Path.home()/'google-cloud-sdk/bin/gcloud')
        web_host = settings.get('GKE_WEB_HOST', '')
        if web_host and not re.fullmatch(r'[a-z0-9]([a-z0-9.-]*[a-z0-9])?', web_host):
            raise ValueError('GKE_WEB_HOST must be a plain host name such as 1-2-3-4.sslip.io')
        web_ip_name = settings.get('GKE_WEB_IP_NAME') or cls.web_ip_name
        if not re.fullmatch(r'[a-z]([a-z0-9-]{0,61}[a-z0-9])?', web_ip_name):
            raise ValueError('GKE_WEB_IP_NAME must be a Compute Engine address name')
        return cls(project=project, zone=zone, cluster=cluster,
                   machine=settings.get('GKE_MACHINE_TYPE') or cls.machine,
                   nodes=nodes, max_nodes=max_nodes, gcloud=gcloud, web_host=web_host, web_ip_name=web_ip_name)

    @property
    def region(self):
        return self.zone.rsplit('-', 1)[0]

    @property
    def registry(self):
        return f'{self.region}-docker.pkg.dev/{self.project}/hospital-lake'

    @property
    def context(self):
        return f'gke_{self.project}_{self.zone}_{self.cluster}'


def environment(cfg, kubeconfig=None, docker_config=None):
    env = dict(os.environ)
    # kubectl needs gke-gcloud-auth-plugin, installed beside gcloud.
    env['PATH'] = str(Path(cfg.gcloud).parent) + os.pathsep + env.get('PATH', '')
    if kubeconfig:
        env['KUBECONFIG'] = str(kubeconfig)
    if docker_config:
        env['DOCKER_CONFIG'] = str(docker_config)
    return env


def gcloud(cfg, *args, capture=False, check=True, kubeconfig=None):
    command = [cfg.gcloud, *[str(a) for a in args], '--project', cfg.project, '--quiet']
    result = subprocess.run(command, text=True, check=check, env=environment(cfg, kubeconfig),
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else result


def cluster_exists(cfg):
    result = gcloud(cfg, 'container', 'clusters', 'list', '--zone', cfg.zone,
                    '--filter', f'name={cfg.cluster}', '--format', 'value(name)', capture=True)
    return cfg.cluster in result.split()


def create_command(cfg):
    return ['container', 'clusters', 'create', cfg.cluster, '--zone', cfg.zone,
            '--machine-type', cfg.machine, '--num-nodes', cfg.nodes,
            '--enable-autoscaling', '--min-nodes', cfg.nodes, '--max-nodes', cfg.max_nodes,
            # pd-standard boot disks: trial projects have only 250 GB of SSD quota.
            '--disk-type', 'pd-standard', '--disk-size', '50', '--release-channel', 'regular',
            # Automatic node upgrades move every pod: keep them at 02:00-06:00 Vietnam time.
            '--maintenance-window-start', '2026-12-12T19:00:00Z', '--maintenance-window-end', '2026-12-12T23:00:00Z',
            '--maintenance-window-recurrence', 'FREQ=DAILY']


def ensure_cluster(cfg, kubeconfig):
    kubeconfig.parent.mkdir(parents=True, exist_ok=True)
    if not cluster_exists(cfg):
        gcloud(cfg, *create_command(cfg))
    gcloud(cfg, 'container', 'clusters', 'get-credentials', cfg.cluster, '--zone', cfg.zone,
           kubeconfig=kubeconfig)
    kubeconfig.chmod(0o600)


def image_ref(cfg, image):
    return cfg.registry + '/' + image[len(LOCAL_PREFIX):] if image.startswith(LOCAL_PREFIX) else image


def push_images(cfg, images, state):
    docker_config = state/'docker'
    docker_config.mkdir(parents=True, exist_ok=True)
    env = environment(cfg, docker_config=docker_config)
    token = gcloud(cfg, 'auth', 'print-access-token', capture=True).strip()
    subprocess.run(['docker', 'login', '-u', 'oauth2accesstoken', '--password-stdin',
                    f'https://{cfg.region}-docker.pkg.dev'], input=token, text=True, check=True, env=env,
                   stdout=subprocess.DEVNULL)
    for image in images:
        if not image.startswith(LOCAL_PREFIX):
            continue  # public images are pulled by the nodes themselves
        remote = image_ref(cfg, image)
        subprocess.run(['docker', 'tag', image, remote], check=True)
        subprocess.run(['docker', 'push', '-q', remote], check=True, env=env)


def pause(cfg):
    """Scale to zero nodes; disks (PVCs) and the cluster remain, compute billing stops."""
    gcloud(cfg, 'container', 'clusters', 'update', cfg.cluster, '--zone', cfg.zone, '--no-enable-autoscaling',
           '--node-pool', 'default-pool')
    gcloud(cfg, 'container', 'clusters', 'resize', cfg.cluster, '--zone', cfg.zone, '--num-nodes', 0,
           '--node-pool', 'default-pool')


def resume(cfg):
    gcloud(cfg, 'container', 'clusters', 'resize', cfg.cluster, '--zone', cfg.zone, '--num-nodes', cfg.nodes,
           '--node-pool', 'default-pool')
    gcloud(cfg, 'container', 'clusters', 'update', cfg.cluster, '--zone', cfg.zone, '--enable-autoscaling',
           '--min-nodes', cfg.nodes, '--max-nodes', cfg.max_nodes, '--node-pool', 'default-pool')


def delete(cfg):
    gcloud(cfg, 'container', 'clusters', 'delete', cfg.cluster, '--zone', cfg.zone)


# ---------------------------------------------------------------- manifests

def spread(labels):
    """Required anti-affinity: at most one matching pod per node."""
    return {'podAntiAffinity': {'requiredDuringSchedulingIgnoredDuringExecution': [
        {'labelSelector': {'matchLabels': dict(labels)}, 'topologyKey': SPREAD_KEY}]}}


def render_images(cfg, documents):
    """Point hospital-lake/* images at Artifact Registry in any pod template."""
    def visit(node):
        if isinstance(node, dict):
            image = node.get('image')
            if isinstance(image, str) and image.startswith(LOCAL_PREFIX):
                node['image'] = image_ref(cfg, image)
                # Project tags are rebuilt in place; never run a node's stale copy.
                node['imagePullPolicy'] = 'Always'
            for key, value in node.items():
                if key != 'image':
                    visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)
    documents = copy.deepcopy(documents)
    visit(documents)
    return documents


def distributed_kafka(documents, brokers=3):
    """3 combined broker/controller nodes on separate machines, RF 3, min ISR 2."""
    documents = copy.deepcopy(documents)
    for doc in documents:
        kind = doc.get('kind')
        if kind == 'KafkaNodePool':
            doc['spec']['replicas'] = brokers
            pool = doc['metadata']['name']
            doc['spec'].setdefault('template', {}).setdefault('pod', {})['affinity'] = spread(
                {'strimzi.io/cluster': doc['metadata']['labels']['strimzi.io/cluster'],
                 'strimzi.io/pool-name': pool})
        elif kind == 'Kafka':
            doc['spec']['kafka']['config'].update({
                'offsets.topic.replication.factor': brokers,
                'transaction.state.log.replication.factor': brokers,
                'transaction.state.log.min.isr': brokers - 1,
                'default.replication.factor': brokers,
                'min.insync.replicas': brokers - 1,
            })
        elif kind == 'KafkaTopic':
            doc['spec']['replicas'] = brokers
            doc['spec'].setdefault('config', {})['min.insync.replicas'] = brokers - 1
    return documents


def spark_application(spec, *, driver_cores='250m', executor_cores='500m'):
    """Drop the node-local ReadWriteOnce volume and request fractional CPUs."""
    spec = copy.deepcopy(spec)
    spec.pop('volumes', None)
    spec['imagePullPolicy'] = 'Always'  # the rebuilt spark:completion tag must be pulled
    for role, request in (('driver', driver_cores), ('executor', executor_cores)):
        part = spec[role]
        part.pop('volumeMounts', None)
        part['coreRequest'] = request
    executor_labels = dict(spec['executor'].get('labels', {}), **{'spark-role': 'executor'})
    # Prefer spreading executors so the demo really uses several machines.
    spec['executor']['affinity'] = {'podAntiAffinity': {'preferredDuringSchedulingIgnoredDuringExecution': [
        {'weight': 100, 'podAffinityTerm': {'labelSelector': {'matchLabels': executor_labels},
                                            'topologyKey': SPREAD_KEY}}]}}
    return spec


def grafana_subpath(documents, host):
    """Serve Grafana at https://<host>/grafana/ behind the website gateway."""
    documents = copy.deepcopy(documents)
    for doc in documents:
        if doc.get('kind') == 'Deployment' and doc['metadata']['name'] == 'grafana':
            container = doc['spec']['template']['spec']['containers'][0]
            container.setdefault('env', []).extend([
                {'name': 'GF_SERVER_ROOT_URL', 'value': f'https://{host}/grafana/'},
                {'name': 'GF_SERVER_SERVE_FROM_SUB_PATH', 'value': 'true'}])
    return documents


def web_manifest(cfg, text):
    if not cfg.web_host:
        raise ValueError('set GKE_WEB_HOST (for example <static-ip-with-dashes>.sslip.io)')
    return text.replace('WEB_HOST', cfg.web_host).replace('WEB_IP_NAME', cfg.web_ip_name)


def htpasswd(user, password):
    """apr1 hash line for nginx auth_basic (openssl is on the deploying machine)."""
    if not re.fullmatch(r'[A-Za-z0-9_.-]{1,32}', user) or len(password) < 8:
        raise ValueError('HOSPITAL_WEB_USER must be simple and HOSPITAL_WEB_PASSWORD at least 8 characters')
    hashed = subprocess.run(['openssl', 'passwd', '-apr1', '-stdin'], input=password, text=True, check=True,
                            stdout=subprocess.PIPE).stdout.strip()
    return f'{user}:{hashed}\n'
