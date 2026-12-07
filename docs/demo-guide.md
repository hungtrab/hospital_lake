# Demo guide: running, hosting and stopping HospitalLake

A short operator guide for the final demo. It answers the questions "how is it
hosted?", "how is it set up?", "how do you start and stop it?" and "what happens
when something breaks?". All data is synthetic.

## 1. Where it runs

| Environment | What it is | Used for |
|---|---|---|
| Laptop, Docker Compose | every service as a container on one machine (`docker-compose.yml`) | development, unit/integration tests |
| Laptop, kind | a local Kubernetes cluster in Docker (`infra/k8s/kind.yaml`) | testing the Kubernetes manifests before the cloud |
| **Google Kubernetes Engine (GKE)** | a real cluster of 4 `e2-standard-2` VMs in `asia-southeast1` | **the demo**: distributed MinIO, 3 Kafka brokers, Spark on several VMs |

The website is served by an nginx gateway pod inside the cluster, exposed by a
Kubernetes Ingress (Google load balancer, static IP). The gateway asks for a
login, only lets through a fixed list of API paths, and adds the backend tokens
itself, so the browser never sees them.

## 2. What Kubernetes does here, in simple terms

Kubernetes is the "operating system" of the cluster: we describe in YAML *what
should be running* (`infra/k8s/...`), and it keeps that true.

| Kubernetes object | Example in this project | Why |
|---|---|---|
| Namespace | `hospital-lake` | everything of the project in one place |
| Deployment | `trino`, `grafana`, `web`, `hospital-api` | stateless services; a crashed pod is recreated |
| StatefulSet + PVC | `minio-0..3`, `clickhouse` | services with data; each pod keeps its own disk after restarts |
| Operator: Strimzi | `kafka/hospital` (3 brokers), topic `hospital.events` | Kafka declared as YAML instead of installed by hand |
| Operator: Spark Operator | `SparkApplication hospital-batch`, `hospital-stream` | Spark driver and executors started as pods, restarted on failure |
| ConfigMap / Secret | Prometheus config, MinIO/ClickHouse passwords | configuration and credentials outside the code |
| Service | `minio:9000`, `trino:8080`, `kafka-bootstrap:9092` | stable names that pods use to find each other |
| CronJob | hourly Gold job, Iceberg maintenance | scheduled batch work |
| Ingress | `web` | the single public entry point |

The cluster autoscaler adds a VM when pods cannot be placed (for example many
Spark executors) and removes it when it is idle.

## 3. One-time setup

```bash
# tools (kubectl, kind, helm) into results/tools/bin
make k8s-tools
# Google Cloud SDK + gke-gcloud-auth-plugin, then: gcloud auth login
# project, APIs, image registry, static IP: see docs/gke.md "Deploy"
# private env file results/gke/gke.env (mode 600, never committed):
#   GKE_PROJECT, GKE_WEB_HOST, random MINIO_*/CLICKHOUSE_*/HOSPITAL_* secrets
make gke-up          # build + push the 5 images, create the cluster, deploy everything
make gke-stream      # start Spark Structured Streaming (2 executors)
make gke-smoke       # end-to-end check: event -> Kafka -> Spark -> ClickHouse -> API
```

For every later shell:

```bash
export PATH=$PWD/results/tools/bin:$HOME/google-cloud-sdk/bin:$PATH
export KUBECONFIG=$PWD/results/gke/kubeconfig HOSPITAL_K8S_TARGET=gke
```

## 4. Start and stop

| Goal | Command | Effect / cost |
|---|---|---|
| See what runs | `make gke-status` or `kubectl get pods -n hospital-lake` | — |
| **Stop for the night** | `make gke-pause` | resizes the cluster to 0 VMs; disks (data) stay, compute billing stops |
| **Start again** | `make gke-resume` | VMs come back, pods restart and reattach their disks; then `make gke-stream` if the stream is not running |
| Stop only the live simulator | website **Streaming → Pause** | Kafka stops receiving new events; everything else keeps running |
| Stop one service | `kubectl -n hospital-lake scale deploy/trino --replicas=0` | `--replicas=1` brings it back |
| Stop the stream | `kubectl -n hospital-lake delete sparkapplication hospital-stream` | the checkpoint stays on MinIO; `make gke-stream` resumes from it |
| Remove everything | `make gke-delete CONFIRM=1` | deletes the cluster; also delete the namespace first, the static IP and registry images (docs/gke.md) |

Even when paused, the persistent disks and the static IP are still billed
(a few USD per day).

## 5. The demo, step by step

The timed presenter version, with what to say at each step, is
[demo-script.md](demo-script.md).

The cluster is assumed to be running already (`make gke-status`; all commands
in [cmd.md](cmd.md)). Open the website and log in. The top menu is the demo:
Overview · Dashboard · Patients · Manual entry · Batch import · Streaming ·
SQL. About ten minutes in this order:

1. **Streaming**: click **Start stream**. *Events sent* grows; **Dashboard**
   (speed layer: in hospital, ICU, admissions and discharges in the last five
   minutes) changes within a minute, and its Gold tables show the batch-layer
   history. Below the stream controls, Prometheus shows Kafka
   backlog, rows processed per second, micro-batch duration, duplicates and
   late events dropped, and whether the stream is up (hover a card for its
   PromQL).
2. **Manual entry**: **Fill example** → **1. Admit** → **2. Transfer to
   ICU** → **3. Discharge**. Each click is one Kafka event; the journey on the
   right is read back from the MongoDB event store (one indexed lookup; Trino
   over Iceberg is the fallback) and each step appears one to three minutes
   after the click. The same patient is on **Patients** (search its
   `P-MAN-DEMO-…` ID).
3. **Batch import**: **Import example batch** (about a minute) writes 15
   synthetic patients with deliberate errors into Bronze under a new batch ID
   and shows SQL versions of the Silver checks (e.g. one duplicate encounter,
   one non-canonical department) and five sample patients. Below: rows, files
   and size of every Iceberg table on MinIO and every ClickHouse table
   (**View** shows 20 rows), and the document count of the MongoDB `events`
   collection.
4. **SQL**: the read-only console: choose **Engine** and an **Example**, click **Run**. On Trino it
   only sees the `lakehouse` catalog (the Iceberg tables, read-only in the
   connector; writes, `ALTER TABLE ... EXECUTE` and session overrides are
   denied by Trino). On ClickHouse it runs as the read-only Grafana user (at
   most 120 s and 500 MB per query). On MongoDB the query is a JSON
   aggregation pipeline (e.g. *Events per type*) run as `hospital_reader`,
   which has only the read role; `$out`, `$merge` and server side JavaScript
   are refused. Typing `DROP TABLE ...` is refused.
5. **Grafana**: `/grafana/` on the same site, log in with `GRAFANA_ADMIN_USER` /
   `GRAFANA_ADMIN_PASSWORD` from `results/gke/gke.env`. Dashboards: Hospital
   Overview, Realtime Operations, Historical Analytics, Advanced Analytics,
   Pipeline Monitoring.
6. End on **Streaming** → **Flush**: pauses the generator and discharges
   the stays opened on the website.

Large batch (outside the website):

```bash
HOSPITAL_K8S_TARGET=gke python -m scripts.k8s --env-file results/gke/gke.env batch --patients 1000000 --shard-patients 50000 --executors 5 --stop-after bronze
```

## 6. When something goes wrong

| Symptom | Check | Fix |
|---|---|---|
| Pod `Pending` | `kubectl describe pod <name>` → "Insufficient cpu" / "max node group size" | wait for the autoscaler, lower `--executors`, or scale idle services to 0 (vCPU quota is 12) |
| Pod `CrashLoopBackOff` | `kubectl logs <pod> --previous` | fix config/secret; Kubernetes keeps retrying by itself |
| Website shows no live data | website **Streaming** status; `kubectl get sparkapplication` | start the simulator; `make gke-stream` |
| Kafka backlog grows | website **Streaming**, "Kafka backlog" | more stream executors: `make gke-stream K8S_EXECUTORS=4` |
| A VM dies | `kubectl get nodes` | nothing by hand: pods move to other VMs, MinIO survives one lost drive, Kafka keeps 3 replicas; measured in `make gke-node-failure` (docs/gke.md) |
| Stream restarted | — | it continues from its checkpoint; `event_id` deduplication prevents double counting |
| Batch failed half-way | driver log: `kubectl logs hospital-batch-driver` | re-run the same command: shards are regenerated identically and Bronze skips a batch ID already loaded |

## 7. Current data size (measured 6 December 2026)

| Batch | Patients | Bronze rows |
|---|---:|---:|
| `scale-3700k` | 3,700,000 | 131,617,632 (generated on 74 Spark tasks in 9.2 min, Bronze in 11.9 min) |
| `scale-1m` | 1,000,000 | 35,563,388 (repeat of the first 20 shards of `scale-3700k`) |
| `scale-1m-b` | 1,000,000 | 35,562,994 (patients 3,700,001–4,700,000; 4.2 min + 4.7 min) |

4.7 million distinct patients and 202.7 million Bronze rows; the Iceberg data
files total 4.59 GB (website: Batch import). One of the four MinIO drives
holds about 4.7 GB (landing 2.2 GB, Bronze 2.2 GB, Silver 0.3 GB); MinIO keeps
data + parity across the four drives, so raw disk use is higher. Silver and
Gold are rebuilt from all of Bronze with
`HOSPITAL_K8S_TARGET=gke python -m scripts.k8s --env-file results/gke/gke.env batch --start-at silver --executors 4 --executor-memory 2g --shuffle-partitions 400`.
