"""Reproducible kind demo, or the distributed GKE deployment with HOSPITAL_K8S_TARGET=gke.

Never changes the user's kubeconfig/context: credentials live under results/.
"""
from __future__ import annotations
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import yaml
from scripts.grafana_smoke import env_file
from scripts import gke
from scripts.k8s_tools import BIN, ROOT

CLUSTER = os.environ.get('HOSPITAL_KIND_CLUSTER', 'hospital-lake-lab')
if not re.fullmatch(r'hospital-lake-[a-z0-9-]{1,32}', CLUSTER):
    raise ValueError('expected a hospital-lake-* demo cluster name')
NAMESPACE = 'hospital-lake'
TARGET = os.environ.get('HOSPITAL_K8S_TARGET', 'kind')
if TARGET not in ('kind', 'gke'):
    raise ValueError('HOSPITAL_K8S_TARGET must be kind or gke')
if TARGET == 'gke':
    STATE = ROOT/'results'/'gke'
else:
    STATE = ROOT/'results'/('k8s' if CLUSTER == 'hospital-lake-lab' else CLUSTER)
KUBECONFIG = STATE/'kubeconfig'
GKE = None  # scripts.gke.GkeConfig, set by main() for the gke target
IMAGES = ['hospital-lake/minio:RELEASE.2025-04-22T22-12-26Z', 'hospital-lake/iceberg-rest:1.9.0',
          'hospital-lake/spark:completion', 'trinodb/trino:483', 'clickhouse/clickhouse-server:25.8.18.1',
          'grafana/grafana:12.2.0', 'prom/prometheus:v3.13.5', 'mongo:8.0']


def context():
    return GKE.context if TARGET == 'gke' else 'kind-'+CLUSTER


def run(command, *, body=None, capture=False):
    env = gke.environment(GKE) if TARGET == 'gke' else None
    return subprocess.run([str(x) for x in command], input=body, text=True, check=True, env=env,
                          stdout=subprocess.PIPE if capture else None).stdout


def kubectl(*args, body=None, capture=False):
    return run([BIN/'kubectl', '--kubeconfig', KUBECONFIG, '--context', context(),
                '-n', NAMESPACE, *args], body=body, capture=capture)

STREAM_TABLES = ['iceberg.bronze.stream_events_raw', 'iceberg.bronze.stream_events_quarantine',
                 'iceberg.silver.realtime_events', 'iceberg.silver.realtime_encounters']
# Spark jobs that reuse the batch SparkApplication (image, catalog, secrets) with another entry point.
SPARK_JOBS = {'mongo-backfill': 'spark/batch/mongo_backfill.py', 'compact': 'spark/batch/compact_tables.py',
              'compact-live': 'spark/batch/compact_tables.py',
              'gold': 'spark/batch/silver_to_gold.py', 'ml': 'spark/ml/los_mlp.py',
              # One run of the nightly recompute now (cutoff 00:00 UTC today); schedule-nightly installs it.
              'nightly': 'spark/batch/nightly_recompute.py'}
NIGHTLY = ROOT/'infra/k8s/spark/nightly-recompute.yaml'
# Trino views over Gold, created after every Gold run.
TRINO_VIEWS = ROOT/'sql/trino/views.sql'


def nightly_schedule(*, gke_target, executors, image_ref):
    """The nightly-recompute ScheduledSparkApplication with this target's image and volumes."""
    obj = yaml.safe_load(NIGHTLY.read_text())
    template = obj['spec']['template']
    if gke_target:
        template = obj['spec']['template'] = gke.spark_application(template)
    template['image'] = image_ref
    template['executor']['instances'] = executors
    return obj


# Jobs of the dashboard on published stays, in the order they run (docs/stays.md).
CLAIMS_STEPS = ('land', 'batch', 'model', 'stream', 'fold')
CLAIMS_FOLD_AT = '0 13 * * *'  # UTC; 20:00 in Vietnam


def claims_objects(step, image_ref):
    """The Kubernetes objects of one step; the SparkApplication comes last."""
    objects = list(yaml.safe_load_all((ROOT/f'infra/k8s/claims/{step}.yaml').read_text()))
    objects[-1]['spec']['image'] = image_ref
    return objects


def claims_schedule(image_ref):
    """The daily run of the fold step."""
    *_, job = claims_objects('fold', image_ref)
    return dict(apiVersion=job['apiVersion'], kind='ScheduledSparkApplication',
                metadata=dict(name='claims-fold-daily', namespace='hospital-lake'),
                spec=dict(schedule=CLAIMS_FOLD_AT, timeZone='Etc/UTC', concurrencyPolicy='Forbid',
                          successfulRunHistoryLimit=2, failedRunHistoryLimit=2, template=job['spec']))


def trino_views():
    """Create or replace the Trino views (the Lambda serving view) through the Trino pod."""
    kubectl('exec','-i','deploy/trino','--','trino',body=TRINO_VIEWS.read_text())


# Visits of one producer run (IDs ES<run>-...) that are still open in the live state.
OPEN_RUN_VISITS = """SELECT encounter_id, patient_id, department FROM iceberg.silver.realtime_encounters
WHERE seen_admission AND event_type <> 'DISCHARGE' AND encounter_id LIKE 'ES{run}-%'
ORDER BY encounter_id"""


# T0 handover: the legacy (batch) patients whose number has this remainder form
# the group that the live hospital takes over. 1 in 2000 is about 2,350 patients
# and their open bed visits fit the live hospital's free ICU beds (2026-12-11).
HANDOVER_SHARD = 'CAST(substr(patient_id, 2) AS bigint) % 2000 = 7'
HANDOVER_VISITS = f"""SELECT 'V', encounter_id, patient_id, encounter_type, department,
CAST(admission_time AS varchar) FROM iceberg.silver.encounters
WHERE discharge_time IS NULL AND encounter_type IN ('icu', 'inpatient', 'emergency')
AND regexp_like(patient_id, '^P[0-9]+$') AND {HANDOVER_SHARD} ORDER BY encounter_id"""
HANDOVER_PATIENTS = f"""SELECT 'P', patient_id FROM iceberg.silver.patients
WHERE regexp_like(patient_id, '^P[0-9]+$') AND {HANDOVER_SHARD} ORDER BY patient_id"""


def ops_bot(secret_file):
    """Install the Telegram ops bot; the token comes from a private, gitignored file."""
    secret = env_file(secret_file) if secret_file.is_file() else {}
    missing = [key for key in ('TELEGRAM_BOT_TOKEN', 'TELEGRAM_ALLOWED_USER_IDS') if not secret.get(key)]
    if missing:
        raise ValueError(f'set {" and ".join(missing)} in {secret_file}')
    apply([dict(apiVersion='v1', kind='Secret', metadata=dict(name='ops-bot-telegram', namespace=NAMESPACE), type='Opaque',
                stringData={key: secret[key] for key in ('TELEGRAM_BOT_TOKEN', 'TELEGRAM_ALLOWED_USER_IDS')})])
    apply_file(ROOT/'infra/k8s/gke/ops-bot.yaml')
    kubectl('rollout', 'restart', 'deploy/ops-bot')  # read a changed Secret
    kubectl('rollout', 'status', 'deploy/ops-bot', '--timeout=300s')


def handover():
    """Hand the legacy open visits and patients of one group to the live simulator."""
    rows = ''.join(kubectl('exec', 'deploy/trino', '--', 'trino', '--output-format', 'TSV', '--execute',
                           query, capture=True) for query in (HANDOVER_VISITS, HANDOVER_PATIENTS))
    lines = [line for line in rows.splitlines() if line.strip()]
    print(f"handover: {sum(l.startswith('V') for l in lines)} open visits, "
          f"{sum(l.startswith('P') for l in lines)} patients")
    if lines:
        kubectl('exec', '-i', 'deploy/hospital-api', '--', 'python', '-m',
                'generators.stream_generator.handover', body='\n'.join(lines) + '\n')


def close_run(run_id):
    """Discharge, through Kafka, the visits a stopped producer run left open (GKE: API pod)."""
    if not re.fullmatch(r'[A-Za-z0-9]{1,24}', run_id or ''):
        raise SystemExit('close-run needs --run-id: 1 to 24 letters or digits (the producer run ID)')
    rows = kubectl('exec','deploy/trino','--','trino','--output-format','TSV','--execute',
                   OPEN_RUN_VISITS.format(run=run_id), capture=True)
    count = sum(1 for line in rows.splitlines() if line.strip())
    print(f'run {run_id}: {count} open visits')
    if count:
        kubectl('exec','-i','deploy/hospital-api','--','python','-m','generators.stream_generator.close_visits',
                body=rows)


def image(name):
    return gke.image_ref(GKE, name) if TARGET == 'gke' else name


def render(documents, path=None):
    """Target-specific manifest changes; kind applies the files unchanged."""
    if TARGET != 'gke':
        return documents
    if path is not None and path.parent.name == 'kafka' and path.name == 'platform.yaml':
        documents = gke.distributed_kafka(documents)
    if path is not None and path.parent.name == 'spark' and path.name == 'storage.yaml':
        # Spark pods use MinIO (S3A) on GKE; a node-local claim would only sit Pending.
        documents = [doc for doc in documents if doc['kind'] != 'PersistentVolumeClaim']
    if path is not None and path.parent.name == 'grafana' and path.name == 'platform.yaml':
        documents = gke.grafana_subpath(documents, GKE.web_host)
    return gke.render_images(GKE, documents)


def apply_file(path):
    text = path.read_text()
    if TARGET == 'gke' and path.name == 'web.yaml':
        text = gke.web_manifest(GKE, text)
    documents = [doc for doc in yaml.safe_load_all(text) if doc]
    apply(render(documents, path))


def apply(objects):
    kubectl('apply', '-f', '-', body=yaml.safe_dump_all(objects, sort_keys=False))


def configmap(name, data):
    apply([dict(apiVersion='v1', kind='ConfigMap', metadata=dict(name=name, namespace=NAMESPACE), data=data)])


def lakehouse(name):
    """Settings of a second set of tables (infra/k8s/gke/iceberg-<name>.yaml) beside the first one."""
    if not name:
        return {}
    if not re.fullmatch(r'[a-z][a-z0-9]{0,15}', name):
        raise SystemExit('LAKEHOUSE must be 1 to 16 lower-case letters or digits')
    root = f'warehouse/{name}/'
    # The topic still holds events of the first tables, so a new checkpoint starts at the end of it.
    return dict(ICEBERG_CATALOG_URI=f'http://iceberg-{name}:8181', ICEBERG_WAREHOUSE=f's3://{root}',
                REALTIME_CHECKPOINT_LOCATION=f's3a://{root}_checkpoints/realtime',
                BATCH_LANDING_URI=f's3a://{root}_landing', KAFKA_STARTING_OFFSETS='latest')


def configure(settings):
    config = dict(MINIO_ENDPOINT='http://minio:9000', MINIO_REGION='us-east-1',
        ICEBERG_CATALOG_URI='http://iceberg-rest:8181', ICEBERG_WAREHOUSE='s3://warehouse/',
        KAFKA_BOOTSTRAP_SERVERS='hospital-kafka-bootstrap:9092', KAFKA_TOPICS='hospital.events',
        KAFKA_STARTING_OFFSETS='earliest', CLICKHOUSE_URL='http://clickhouse:8123', CLICKHOUSE_USER='hospital_writer',
        GRAFANA_URL='http://grafana:3000', TRINO_URL='http://trino:8080',
        MONGO_URL='mongodb://mongodb:27017', MONGO_DATABASE='hospital',
        SPARK_MASTER='k8s://https://kubernetes.default.svc:443', REALTIME_CHECKPOINT_LOCATION='/state/checkpoints/realtime',
        REALTIME_ICU_BEDS=settings['REALTIME_ICU_BEDS'], STREAM_MAX_OFFSETS=settings['STREAM_MAX_OFFSETS'],
        STREAM_TRIGGER=settings['STREAM_TRIGGER'], GOLD_AS_OF=settings['GOLD_AS_OF'],
        GOLD_BED_CAPACITIES=settings.get('GOLD_BED_CAPACITIES',''),
        GOLD_BEDS_PER_1000_PATIENTS=settings['GOLD_BEDS_PER_1000_PATIENTS'])
    if TARGET == 'gke':
        # No volume is shared by pods on different machines: use MinIO through S3A.
        config.update(REALTIME_CHECKPOINT_LOCATION=gke.CHECKPOINT_URI, BATCH_LANDING_URI=gke.LANDING_URI)
        config.update(lakehouse(settings.get('LAKEHOUSE')))
    configmap('hospital-config', config)
    keys=['MINIO_ACCESS_KEY','MINIO_SECRET_KEY','CLICKHOUSE_PASSWORD','CLICKHOUSE_ADMIN_PASSWORD',
          'CLICKHOUSE_GRAFANA_PASSWORD','GRAFANA_ADMIN_USER','GRAFANA_ADMIN_PASSWORD',
          'MONGO_ADMIN_PASSWORD','MONGO_WRITER_PASSWORD','MONGO_READER_PASSWORD']
    if TARGET == 'gke':
        keys += ['HOSPITAL_SERVICE_TOKEN','HOSPITAL_ADMIN_TOKEN']
        apply([dict(apiVersion='v1',kind='Secret',metadata=dict(name='web-auth',namespace=NAMESPACE),type='Opaque',
                    stringData={'htpasswd':gke.htpasswd(settings['HOSPITAL_WEB_USER'],settings['HOSPITAL_WEB_PASSWORD'])})])
        configmap('hospital-web-config', {key:settings[key] for key in ('SIM_START_DATE','SIM_PROFILE','SIM_DAILY_VISITS','SIM_TEMPLATES') if key in settings})
    apply([dict(apiVersion='v1',kind='Secret',metadata=dict(name='hospital-secrets',namespace=NAMESPACE),
                type='Opaque',stringData={key:settings[key] for key in keys})])
    configmap('minio-bootstrap', {'bootstrap.sh':(ROOT/'infra/docker/minio/bootstrap.sh').read_text()})
    configmap('clickhouse-bootstrap', {'bootstrap.sh':(ROOT/'infra/docker/clickhouse/bootstrap.sh').read_text(),
                                      'schema.sql':'\n'.join((ROOT/'sql/clickhouse'/name).read_text()
                                                               for name in ('live_schema.sql','create_stay_events.sql'))})
    configmap('clickhouse-metrics', {'prometheus.xml':(ROOT/'infra/k8s/clickhouse/prometheus.xml').read_text(),
                                    'system-logs.xml':(ROOT/'infra/docker/clickhouse/system-logs.xml').read_text()})
    configmap('mongodb-init', {'create-users.js':(ROOT/'infra/docker/mongodb/create-users.js').read_text()})
    configmap('kafka-metrics', {'metrics.yaml':'lowercaseOutputName: true\nrules:\n  - pattern: ".*"\n'})
    trino=ROOT/'infra/docker/trino'
    configmap('trino-config', {'config.properties':(trino/'config.properties').read_text(),
                              'jvm.config':(trino/'jvm.config').read_text(),
                              'access-control.properties':(trino/'access-control.properties').read_text(),
                              'rules.json':(trino/'rules.json').read_text(),
                              'iceberg.properties':(trino/'catalog/iceberg.properties').read_text(),
                              'lakehouse.properties':(trino/'catalog/lakehouse.properties').read_text()})
    grafana=ROOT/'dashboard/grafana'
    configmap('grafana-datasources', {'hospital.yaml':(grafana/'provisioning/datasources/hospital.yaml').read_text()})
    configmap('grafana-provider', {'hospital.yaml':(grafana/'provisioning/dashboards/hospital.yaml').read_text()})
    configmap('grafana-dashboards', {p.name:p.read_text() for p in (grafana/'dashboards').glob('*.json')})
    configmap('prometheus-config', {'prometheus.yml':(ROOT/'infra/k8s/prometheus/prometheus.yml').read_text()})


def bootstrap_job(name, image_name, files):
    kubectl('delete','job',name,'--ignore-not-found=true','--wait=true')
    volume=dict(name='bootstrap',configMap=dict(name=name))
    mounts=[dict(name='bootstrap',mountPath='/'+key,subPath=key) for key in files]
    container=dict(name='bootstrap',image=image(image_name),command=['/bin/sh','/bootstrap.sh'],volumeMounts=mounts,
                   envFrom=[{'configMapRef':{'name':'hospital-config'}},{'secretRef':{'name':'hospital-secrets'}}])
    job=dict(apiVersion='batch/v1',kind='Job',metadata=dict(name=name,namespace=NAMESPACE),
             spec=dict(backoffLimit=2,template=dict(spec=dict(restartPolicy='Never',containers=[container],volumes=[volume]))))
    apply([job])
    try:
        kubectl('wait','--for=condition=complete','job/'+name,'--timeout=300s')
    except subprocess.CalledProcessError:
        kubectl('logs','job/'+name)
        raise


def create_cluster():
    STATE.mkdir(parents=True,exist_ok=True)
    clusters=run([BIN/'kind','get','clusters'],capture=True).splitlines()
    if CLUSTER not in clusters:
        run([BIN/'kind','create','cluster','--name',CLUSTER,'--config',ROOT/'infra/k8s/kind.yaml',
             '--kubeconfig',KUBECONFIG,'--wait','120s'])
    else:
        run(['docker','start',CLUSTER+'-control-plane'])
        KUBECONFIG.write_text(run([BIN/'kind','get','kubeconfig','--name',CLUSTER],capture=True))
    KUBECONFIG.chmod(0o600)
    deadline = time.monotonic() + 120
    while True:
        try:
            if kubectl('get', '--raw=/readyz', capture=True).strip() == 'ok':
                break
        except subprocess.CalledProcessError:
            pass  # A resumed kind node starts its API server asynchronously.
        if time.monotonic() >= deadline:
            raise TimeoutError('kind API server did not become ready')
        time.sleep(2)
    kubectl('apply','-f',ROOT/'infra/k8s/namespace.yaml')


def operators():
    helm=[BIN/'helm','--kubeconfig',KUBECONFIG,'--kube-context',context()]
    for name,repo,chart,version,values in [
        ('strimzi','https://strimzi.io/charts/','strimzi-kafka-operator','0.48.0','strimzi-values.yaml'),
        ('spark-operator','https://kubeflow.github.io/spark-operator','spark-operator','2.4.0','spark-operator-values.yaml')]:
        run([*helm,'upgrade','--install',name,chart,'--repo',repo,'--version',version,
             '--namespace','hospital-system','--create-namespace','-f',ROOT/'infra/helm'/values,
             '--wait','--timeout','10m'])


def deploy(settings):
    if TARGET == 'gke':
        gke.ensure_cluster(GKE, KUBECONFIG)
        kubectl('apply','-f',ROOT/'infra/k8s/namespace.yaml')
        gke.push_images(GKE, IMAGES+gke.WEB_IMAGES, STATE)
    else:
        docker_root=run(['docker','info','--format','{{.DockerRootDir}}'],capture=True).strip()
        if shutil.disk_usage(docker_root).free < 10*1024**3:
            raise RuntimeError('Kubernetes image import needs at least 10 GiB free in Docker storage; free space before deploying')
        create_cluster()
        for name in IMAGES:
            if subprocess.run(['docker','image','inspect',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
                run(['docker','pull',name])
        run([BIN/'kind','load','docker-image','--name',CLUSTER,*IMAGES])
    configure(settings)
    operators()
    minio = 'infra/k8s/gke/minio-distributed.yaml' if TARGET == 'gke' else 'infra/k8s/minio/platform.yaml'
    apply_file(ROOT/minio)
    kubectl('rollout','status','statefulset/minio','--timeout=600s')
    bootstrap_job('minio-bootstrap',IMAGES[0],['bootstrap.sh'])
    kubectl('apply','-f',ROOT/'infra/k8s/prometheus/rbac.yaml')
    for component in ['iceberg','trino','clickhouse','mongodb','grafana','prometheus','kafka']:
        apply_file(ROOT/f'infra/k8s/{component}/platform.yaml')
    apply_file(ROOT/'infra/k8s/spark/storage.yaml')
    apply_file(ROOT/'infra/k8s/kafka/producer.yaml')
    for kind,name in [('statefulset','iceberg-rest'),('statefulset','clickhouse'),('statefulset','mongodb'),('deployment','trino'),
                      ('deployment','grafana'),('deployment','prometheus')]:
        kubectl('rollout','status',kind+'/'+name,'--timeout=600s')
    bootstrap_job('clickhouse-bootstrap',IMAGES[4],['bootstrap.sh','schema.sql'])
    kubectl('wait','kafka/hospital','--for=condition=Ready','--timeout=600s')
    kubectl('wait','kafkatopic/hospital.events','kafkatopic/hospital.dlq','--for=condition=Ready','--timeout=300s')
    if TARGET == 'gke':
        apply_file(ROOT/'infra/k8s/gke/web.yaml')
        for name in ('hospital-api','web'):
            kubectl('rollout','status','deployment/'+name,'--timeout=600s')
        print(f'Website: https://{GKE.web_host}/ (certificate provisioning can take 15-60 minutes)', flush=True)


def spec_matches(actual, desired):
    """Ignore API defaulted fields, but compare every requested field."""
    if isinstance(desired, dict):
        return isinstance(actual, dict) and all(spec_matches(actual.get(k), v) for k,v in desired.items())
    if isinstance(desired, list):
        return isinstance(actual, list) and len(actual)==len(desired) and all(
            spec_matches(a,b) for a,b in zip(actual,desired))
    return actual==desired


def wait_application(name, desired, timeout=1200, *, previous_submission=None, expected_executors=None):
    deadline=time.monotonic()+timeout
    previous=None
    while time.monotonic()<deadline:
        app=json.loads(kubectl('get','sparkapplication',name,'-o','json',capture=True))
        observed=app.get('status',{})
        status=observed.get('applicationState',{})
        state=status.get('state','PENDING')
        if state!=previous:
            print(f'{name}: {state}',flush=True)
            previous=state
        fresh=(previous_submission is None or
               bool(observed.get('submissionID')) and observed['submissionID']!=previous_submission)
        running=sum(value=='RUNNING' for value in observed.get('executorState',{}).values())
        if fresh and state==desired and (expected_executors is None or running>=expected_executors):return
        # SUBMISSION_FAILED is retried by the operator; FAILED is terminal.
        if fresh and state=='FAILED':
            raise RuntimeError(f'{name}: {status}')
        time.sleep(5)
    raise TimeoutError(f'{name} did not reach {desired}')


def smoke():
    name='hospital-realtime-smoke'
    kubectl('delete','job',name,'--ignore-not-found=true','--wait=true')
    output='/tmp/k8s-realtime.json' if TARGET == 'gke' else '/state/results/k8s-realtime.json'
    container=dict(name='smoke',image=image(IMAGES[2]),
        imagePullPolicy='Always' if TARGET == 'gke' else 'IfNotPresent',
        command=['python3','-m','scripts.realtime_smoke','--timeout','300','--output',output],
        envFrom=[{'configMapRef':{'name':'hospital-config'}},{'secretRef':{'name':'hospital-secrets'}}])
    spec=dict(restartPolicy='Never',securityContext={'fsGroup':185},containers=[container])
    if TARGET != 'gke':  # the report lands on the shared single-node volume
        container['volumeMounts']=[dict(name='state',mountPath='/state')]
        spec['volumes']=[dict(name='state',persistentVolumeClaim={'claimName':'spark-state'})]
    apply([dict(apiVersion='batch/v1',kind='Job',metadata=dict(name=name,namespace=NAMESPACE),
                spec=dict(backoffLimit=0,template=dict(spec=spec)))])
    try:
        kubectl('wait','--for=condition=complete','job/'+name,'--timeout=900s')
    finally:
        kubectl('logs','job/'+name)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['create','deploy','status','batch','stream',*SPARK_JOBS,'schedule-nightly',
                                          'claims','claims-schedule','views','ops-bot','smoke','produce',
                                          'stop-producer','close-run','handover','stop','resume','delete','forward'])
    parser.add_argument('--yes',action='store_true',help='confirm delete (GKE: removes the cluster; see docs/gke.md for leftovers)')
    parser.add_argument('--env-file',type=Path,default=ROOT/'.env')
    parser.add_argument('--patients',type=int,default=1000)
    parser.add_argument('--executors',type=int,default=2)
    parser.add_argument('--step',choices=CLAIMS_STEPS,help='claims: the job to run')
    parser.add_argument('--image',help='schedule-nightly, claims: Spark image reference (default: the deployed spark:completion)')
    parser.add_argument('--rate',type=int,default=100)
    parser.add_argument('--run-id',help='close-run: producer run ID whose open visits are discharged')
    parser.add_argument('--batch-id',help='batch action: Bronze batch id (default k8s-demo-<patients>-42)')
    parser.add_argument('--start-at',choices=['generate','silver'],default='generate',help='batch: silver = rebuild Silver/Gold from existing Bronze only')
    parser.add_argument('--first-shard',type=int,default=0,help='batch: continue patient IDs after an earlier sharded batch')
    parser.add_argument('--shard-patients',type=int,default=0,help='batch: distributed generation, patients per shard')
    parser.add_argument('--stop-after',choices=['bronze','gold'],default='gold',help='batch: stop after Bronze')
    parser.add_argument('--shuffle-partitions',type=int,default=0,help='batch: spark.sql.shuffle.partitions')
    parser.add_argument('--silver-entities',nargs='+',default=[],choices=['patients','encounters','lab_results','bed_events','medications','vitals'],help='batch: rebuild only these Silver tables, then Gold')
    parser.add_argument('--executor-cores',type=int,help='batch jobs: cores per executor (GKE requests the same)')
    parser.add_argument('--executor-memory',help='batch jobs: executor heap, e.g. 6g')
    parser.add_argument('--node-pool',help='batch jobs: schedule driver and executors on this GKE node pool')
    parser.add_argument('--timeout',type=int,help='seconds to wait for batch COMPLETED (3600) or stream RUNNING (1200)')
    parser.add_argument('--service',default='grafana')
    parser.add_argument('--port',type=int,default=3000)
    parser.add_argument('--local-port',type=int,help='host port for forward; defaults to --port')
    args=parser.parse_args()
    if args.patients < 1 or args.executors < 1 or args.rate < 1:
        parser.error('patients, executors and rate must be positive')
    if args.action=='claims' and not args.step:
        parser.error('claims needs --step')
    if args.start_at=='silver' and args.stop_after=='bronze':
        parser.error('--start-at silver with --stop-after bronze leaves nothing to run')
    if args.silver_entities and args.stop_after=='bronze':
        parser.error('--silver-entities needs Silver to run; drop --stop-after bronze')
    if args.batch_id is not None and not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', args.batch_id):
        parser.error('batch-id must contain only letters, digits, underscores or hyphens')
    if not all((BIN/name).is_file() for name in ['kind','kubectl','helm']):
        parser.error('run python -m scripts.k8s_tools first')
    settings={**env_file(ROOT/'.env.example'),**env_file(args.env_file),
              **{k:v for k,v in os.environ.items() if k.startswith('GKE_') or k=='GCLOUD'}}
    global GKE
    if TARGET=='gke':
        GKE=gke.GkeConfig.from_settings(settings)
    elif args.action in ('resume','delete','ops-bot'):
        parser.error(f'{args.action} is only for HOSPITAL_K8S_TARGET=gke')
    if args.action=='create':
        if TARGET=='gke':gke.ensure_cluster(GKE,KUBECONFIG)
        else:create_cluster()
    elif args.action=='deploy':deploy(settings)
    elif args.action=='status':kubectl('get','pods,svc,pvc,sparkapplications')
    elif args.action=='views':trino_views()
    elif args.action=='ops-bot':ops_bot(STATE/'telegram.env')
    elif args.action=='schedule-nightly':
        apply([nightly_schedule(gke_target=TARGET=='gke',executors=args.executors,
                                image_ref=args.image or image('hospital-lake/spark:completion'))])
    elif args.action=='claims-schedule':
        apply([claims_schedule(args.image or image('hospital-lake/spark:completion'))])
    elif args.action=='claims':
        objects=claims_objects(args.step,args.image or image('hospital-lake/spark:completion'))
        name=objects[-1]['metadata']['name']
        kubectl('delete','sparkapplication',name,'--ignore-not-found=true','--wait=true')  # the checkpoint stays
        apply(objects)
        wait_application(name,'RUNNING' if args.step=='stream' else 'COMPLETED',timeout=args.timeout or 3600)
    elif args.action in ('batch','stream',*SPARK_JOBS):
        name='hospital-'+args.action
        obj=yaml.safe_load((ROOT/f'infra/k8s/spark/hospital-{"stream" if args.action=="stream" else "batch"}.yaml').read_text())
        if args.action in SPARK_JOBS:
            # Same image and settings as the batch job; only the entry point differs.
            obj['metadata']['name']=name
            for role in ('driver','executor'):
                obj['spec'][role]['labels']={'app':name}
            obj['spec']['mainApplicationFile']=f'local:///opt/hospital-lake/{SPARK_JOBS[args.action]}'
            # compact rewrites every streaming table: stop the stream first (make gke-compact does).
            # compact-live only touches the tables the stream appends to, while it runs.
            obj['spec']['arguments']={'compact':[arg for table in STREAM_TABLES for arg in ('--table',table)],
                                      'compact-live':['--live']}.get(args.action,[])
        image_id = run(['docker','image','inspect','--format','{{.Id}}',obj['spec']['image']],capture=True).strip()
        if TARGET=='gke':
            obj['spec']=gke.spark_application(obj['spec'])
            obj['spec']['image']=image(obj['spec']['image'])
        for role in ('driver','executor'):
            obj['spec'][role]['labels']['hospital-image-revision'] = image_id.split(':')[-1][:32]
        obj['spec']['executor']['instances']=args.executors
        previous_submission=None
        if args.action in SPARK_JOBS:
            kubectl('delete','sparkapplication',name,'--ignore-not-found=true','--wait=true')
        elif args.action=='batch':
            obj['spec']['arguments']=['--patients',str(args.patients),'--seed','42','--batch-id',args.batch_id or f'k8s-demo-{args.patients}-42']
            if TARGET=='gke':  # driver-local scratch; executors read the MinIO landing copy
                obj['spec']['arguments']+=['--input-root','/tmp/generated']
            if args.shard_patients:
                obj['spec']['arguments']+=['--shard-patients',str(args.shard_patients)]
                if args.first_shard:
                    obj['spec']['arguments']+=['--first-shard',str(args.first_shard)]
            if args.start_at=='silver':
                obj['spec']['arguments']+=['--start-at','silver']
            if args.stop_after=='bronze':
                obj['spec']['arguments']+=['--stop-after','bronze']
            if args.shuffle_partitions:
                obj['spec']['arguments']+=['--shuffle-partitions',str(args.shuffle_partitions)]
            if args.silver_entities:
                obj['spec']['arguments']+=['--silver-entities',*args.silver_entities]
            kubectl('delete','sparkapplication',name,'--ignore-not-found=true','--wait=true')
        else:
            current=kubectl('get','sparkapplication',name,'--ignore-not-found=true','-o','json',capture=True)
            if current:
                current=json.loads(current)
                if not spec_matches(current.get('spec',{}),obj['spec']):
                    previous_submission=current.get('status',{}).get('submissionID','')
        if args.action!='stream':
            executor=obj['spec']['executor']
            if args.executor_cores:
                executor['cores']=args.executor_cores
                executor['coreRequest']=str(args.executor_cores)
                obj['spec']['sparkConf']['spark.executor.extraJavaOptions']=f'-XX:ActiveProcessorCount={args.executor_cores}'
            if args.executor_memory:
                executor['memory']=args.executor_memory
                executor['memoryOverhead']='1g'
            if args.node_pool:
                for role in ('driver','executor'):
                    obj['spec'][role]['nodeSelector']={'cloud.google.com/gke-nodepool':args.node_pool}
                    # A temporary batch pool is tainted so live services stay on the default pool.
                    obj['spec'][role]['tolerations']=[{'key':'hospital-lake/batch','operator':'Exists','effect':'NoSchedule'}]
        # Applying an existing SparkApplication spec lets its operator handle
        # resubmission; checkpoints/state are deliberately preserved.
        apply([obj])
        wait_application(name,'RUNNING' if args.action=='stream' else 'COMPLETED',
                         timeout=args.timeout or (1200 if args.action=='stream' else 3600),
                         previous_submission=previous_submission,
                         expected_executors=args.executors if args.action=='stream' else None)
        if args.action in ('gold','nightly'):
            trino_views()  # idempotent; the views read the newest Gold snapshot at query time
    elif args.action=='smoke':smoke()
    elif args.action=='produce':
        kubectl('patch','deployment','stream-generator','--type=strategic','-p',json.dumps({'spec':{'replicas':1,
            'template':{'spec':{'containers':[{'name':'stream-generator','args':['--rate',str(args.rate),'--duration','3600']}]}}}}))
    elif args.action=='stop-producer':kubectl('scale','deployment/stream-generator','--replicas=0')
    elif args.action=='close-run':close_run(args.run_id)
    elif args.action=='handover':handover()
    elif args.action=='stop':
        if TARGET=='gke':gke.pause(GKE)
        else:run(['docker','stop',CLUSTER+'-control-plane'])
    elif args.action=='resume':gke.resume(GKE)
    elif args.action=='delete':
        if not args.yes:parser.error('delete removes the GKE cluster and its persistent disks; pass --yes')
        gke.delete(GKE)
    elif args.action=='forward':kubectl('port-forward','service/'+args.service,f'{args.local_port or args.port}:{args.port}')


if __name__=='__main__':
    main()
