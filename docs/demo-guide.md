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
| StatefulSet + PVC | `minio-0..3`, `clickhouse`, `mongodb` | services with data; each pod keeps its own disk after restarts |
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

## 5. The demo, tab by tab

All data is synthetic. Open the website and log in; the menu at the top has
seven tabs. The language button switches English and Vietnamese.

### Before the audience arrives (15 minutes before)

| Check | How | Expected |
|---|---|---|
| Pods | `kubectl get pods -n hospital-lake -o wide` | all `Running`, spread over four VMs; `mongodb-0` ready |
| Stream job | `kubectl get sparkapplication -n hospital-lake` | `hospital-stream` RUNNING |
| Quiet start | **Streaming** tab | generator paused, Kafka backlog near 0 |
| Warm the slow pages | open **Batch import** once, then **SQL** → Trino → *Admissions per department (Gold)* → **Run** | the storage table and the query result appear (the first load takes about 30 s) |

### Overview

- **Enter:** nothing. Do not press *Start simulation* here; the stream is
  started from the **Streaming** tab.
- **Shows:** the simulated hospital today: inpatients by department, lab
  results today.
- **Say:** "A synthetic hospital of about 5,300 visits a day, calibrated on
  published yearly figures."

### Streaming

- **Click:** **Start stream**. At the end of the demo, **Flush**, then confirm.
- **Shows:** *Events sent* grows. Below, Prometheus cards for the last
  30 minutes: Kafka backlog, rows processed per second, micro-batch duration,
  duplicates, late events and whether the stream is up (hover a card for its
  PromQL).
- **Say:** "The speed layer: events go to Kafka, Spark Structured Streaming
  reads them in micro-batches and writes Iceberg, ClickHouse and MongoDB."
- **Flush** pauses the generator and discharges the stays opened on the website,
  as ordinary Kafka events; nothing is deleted.

### Manual entry

| Field | Enter |
|---|---|
| Demo patient code | click **Fill example**: it writes `DEMO-` and 5 digits, e.g. `DEMO-48213` (capital letters, digits and `-`, at most 24) |
| Age (optional) | 67 (filled by the example) |
| Condition group (optional) | the first group (filled by the example) |
| Admitting department | Internal medicine (filled by the example) |

- **Click in order:** **1. Admit** → wait until the admission is in the journey
  → **2. Transfer to ICU** → **3. Discharge**. Each button is one Kafka event and
  unlocks the next one.
- **Shows:** the line above the journey gives the patient: name, patient ID
  `P-MAN-DEMO-48213`, department and bed. Each step appears in the journey on
  the right one to three minutes after the click (the page checks every 15 s).
- **Say:** "The journey is read from MongoDB: one index lookup on the visit
  instead of a lakehouse scan."
- **Note the patient ID** for the **Patients** and **SQL** tabs.

### Batch import

- **Click:** **Import example batch** (about a minute). **View** next to a table
  shows 20 rows. **Refresh** reloads the sizes.
- **Shows:** 15 synthetic patients with deliberate errors written to the Bronze
  tables under a new batch ID, the Silver quality checks as SQL (one duplicate
  encounter, one non canonical department and others), five sample patients.
  Below: rows, files and size of every Iceberg table on MinIO, every ClickHouse
  table, and the MongoDB `events` collection (documents, size, indexes).
- **Say:** "The batch layer: Bronze keeps what arrived, Silver rejects bad rows
  with a reason, Gold aggregates. Iceberg on MinIO is the source of truth;
  ClickHouse and MongoDB are serving copies."

### Dashboard

- **Enter:** nothing; **Refresh** if needed.
- **Shows:** top, *Right now · speed layer* from ClickHouse (in hospital, ICU,
  admissions and discharges in the last five minutes); bottom, *History · batch
  layer (Gold)* through Trino; then the data path.
- **Say:** "Lambda architecture: the two layers are served side by side."

### Patients

| Field | Enter |
|---|---|
| Search | the code from **Manual entry**, e.g. `DEMO-48213` (a part of the code is enough) |
| Status, department, lab, dates | leave empty; or Status *Inpatient* to list current stays |

- **Click** the visit to open its journey; **Close** to return.
- **Say:** "Every visit can be found by patient or visit code."

### SQL

Choose **Engine**, then **Example**, then **Run**. The text box can be edited.

| Engine | Example to run | Shows |
|---|---|---|
| Trino · Iceberg lakehouse | *Admissions per department (Gold)* | historical admissions and mean stay from Gold |
| Trino · Iceberg lakehouse | *Quarantine reasons (Silver)* | rejected rows per entity and reason |
| ClickHouse · serving | *Current hospital state* | the live census that the dashboard shows |
| MongoDB · event store | *Events per type* | number of stored events per event type |
| MongoDB · event store | *Admissions per department* | admissions counted from the documents |

Two things to type:

- MongoDB, the events of the manual patient (a JSON object is a filter):
  `{"patient_id": "P-MAN-DEMO-48213"}`
- Trino, to show that the console is read only: `DROP TABLE lakehouse.gold.department_daily_metrics`
  is refused before it reaches Trino. On MongoDB, `[{"$out": "copy"}]` is refused
  the same way.

- **Say:** "Trino answers historical SQL over Iceberg, ClickHouse the live
  aggregates, MongoDB the events as documents. All three users are read only
  in the engine, not only in the website."

### Recommended order (about 8 minutes)

1. Terminal: `kubectl get pods -n hospital-lake -o wide` (Kubernetes, pods on four VMs).
2. **Streaming** → **Start stream**.
3. **Manual entry** → **Fill example** → **1. Admit** (it takes one to three minutes, so move on).
4. **Batch import** → **Import example batch**, then the storage table.
5. **Dashboard**.
6. **SQL**: Trino *Admissions per department (Gold)*, then MongoDB *Events per type*.
7. **Manual entry** → **2. Transfer to ICU** → **3. Discharge**; the journey grows.
8. **Patients**: search the `DEMO-` code.
9. **Streaming** → **Flush**.

If a step is slow: the journey waits for the next micro-batch, so show
**Streaming** (rows per second) and come back; if the storage table is still
loading, continue with **Dashboard**; if a page says the data source is not
ready, run the same query on **SQL** or show the slide with the measured
results.

Grafana is at `/grafana/` on the same site (login `GRAFANA_ADMIN_USER` /
`GRAFANA_ADMIN_PASSWORD` from `results/gke/gke.env`): Hospital Overview,
Realtime Operations, Historical Analytics, Advanced Analytics, Pipeline
Monitoring.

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
