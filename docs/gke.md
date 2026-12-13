# Distributed deployment on Google Kubernetes Engine

kind (`make k8s-up`, [kubernetes.md](kubernetes.md)) stays the development
target: every "node" is a container on one host. `make gke-up` runs the same
manifests on several real virtual machines, so replication and machine loss
can actually be demonstrated. All data is synthetic.

## What runs where

| Layer | kind | GKE (`HOSPITAL_K8S_TARGET=gke`) |
|---|---|---|
| Nodes | 1 host | 4 × `e2-standard-2` VMs, autoscaling 4–6 (`asia-southeast1-a`) |
| MinIO | 1 pod, 1 volume | 4 pods on 4 nodes, one 20 GiB PD each, one erasure set (`infra/k8s/gke/minio-distributed.yaml`) |
| Kafka (Strimzi, KRaft) | 1 broker, RF 1 | 3 broker/controller pods on 3 nodes, RF 3, `min.insync.replicas=2` |
| Spark (Spark Operator) | driver/executors share a node-local volume | no shared volume: streaming checkpoints at `s3a://warehouse/_checkpoints/realtime`, batch landing at `s3a://warehouse/_landing` (MinIO through Hadoop S3A) |
| Website | Cloudflare Worker on the VPS | nginx gateway (2 replicas) + `hospital-api`, Google HTTPS load balancer, Google-managed certificate |
| Hourly Gold job | `live-batch` loop container | Kubernetes CronJob `live-daily-gold` |
| Nightly recompute | — | `ScheduledSparkApplication` `nightly-recompute`, 01:17 UTC (`make gke-schedule-nightly`; one run now: `make gke-nightly`) |
| Images | `kind load` | pushed to Artifact Registry; project images use `imagePullPolicy: Always` |

`scripts/gke.py` holds everything GKE-specific (cluster lifecycle, image push,
manifest rendering); `scripts/k8s.py` calls it only for the `gke` target, so
kind manifests are applied unchanged. Two waits became more lenient for both
targets: the default batch wait is now 3,600 s (`--timeout`) and the MinIO
rollout wait 600 s.

Still single-replica on GKE: ClickHouse, the Iceberg REST catalog (SQLite),
Trino coordinator, Grafana, Prometheus and the simulator API. Their volumes are
zonal persistent disks, so after a node loss they are rescheduled and reattach
their disk, but they are unavailable meanwhile.

## One-command setup

After the one-time Google Cloud steps of the next section (project, billing,
APIs, Artifact Registry repository, static IP), two commands build the whole
system:

```bash
make gke-env PROJECT=<project-id> WEB_IP=<static-ip> PYTHON=.venv/bin/python   # results/gke/gke.env, random secrets, mode 600
make gke-setup PYTHON=.venv/bin/python
```

`gke-env` never overwrites an existing file. `gke-setup` runs, in order:
`gke-up` (images, cluster, services, website), then the published stays of
[stays.md](stays.md): `land` (downloads the DATASUS files inside the cluster),
`batch` (Bronze, Silver, Gold and the replay source), `model` (long-stay
network), `stream` (topic and streaming job), the evening fold schedule, and the
Telegram ops bot when `results/gke/telegram.env` exists. After a failure the
remaining steps can be run one by one: `make gke-up`, `make gke-claims STEP=land`
(and `batch`, `model`, `stream`), `make gke-claims-schedule`, `make gke-ops-bot`.
Rerunning `STEP=stream` resubmits the streaming job; its checkpoint survives.
The website's event sender waits until `batch` has written the replay source
(its status shows `ReplayNotReady` meanwhile), then sends the first days. The earlier synthetic hospital (`gke-stream`,
`gke-schedule-nightly`) is not started: the cluster has no memory for both.

## Deploy

```bash
# once: Google Cloud SDK with kubectl + gke-gcloud-auth-plugin, `gcloud auth login`
gcloud projects create <project-id> && gcloud billing projects link <project-id> --billing-account <id>
gcloud services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com --project <project-id>
gcloud artifacts repositories create hospital-lake --repository-format=docker --location=asia-southeast1 --project <project-id>
gcloud compute addresses create hospital-lake-web --global --project <project-id>   # note the IP

# private env file (mode 600, gitignored): GKE_PROJECT, GKE_WEB_HOST=<ip-with-dashes>.sslip.io,
# random MINIO_*/CLICKHOUSE_*/GRAFANA_ADMIN_PASSWORD/HOSPITAL_* values, SIM_START_DATE
make gke-up                      # builds the 5 project images, pushes them, deploys (GKE_ENV=results/gke/gke.env)
make gke-stream                  # Structured Streaming, 2 executors
make gke-smoke                   # end-to-end realtime gate
make gke-batch K8S_PATIENTS=10000 K8S_EXECUTORS=4
make gke-node-failure            # deletes one VM under load (see below)
make gke-pause / make gke-resume # 0 nodes keeps disks, stops compute billing
make gke-delete CONFIRM=1        # removes the cluster and its node VMs (see below)
```

`gke-delete` removes the cluster. Resources created around it may outlive it
and keep costing money: persistent disks of volume claims, the load balancer
the Ingress created, the reserved static IP and the Artifact Registry images.
Deleting the `hospital-lake` namespace before the cluster releases the disks
and the load balancer; remove the IP (`gcloud compute addresses delete`) and
images, or the whole project, by hand.

The kubeconfig and the Artifact Registry login are written under
`results/gke/`; `~/.kube` and `~/.docker` are not touched.

Trial projects have 12 vCPUs in total and 250 GB of SSD quota, hence
`e2-standard-2` nodes with standard boot disks.

## Website

> Since 2026-12-12 the website shows the published stays (`docs/stays.md`): API `dashboard/claims/server.py`, pages
> `dashboard/claims/static`. The gateway rules below still hold; the simulator controls are gone and `POST /api/faults`
> is the only writing call. `hospital-stream`, `nightly-recompute`, `live-daily-gold` and the ops bot are stopped.

`https://<GKE_WEB_HOST>/` asks for the `HOSPITAL_WEB_USER` login and serves the
same pages as the VPS. The gateway (`infra/deploy/nginx/`) applies the rules of
`dashboard/hospital/worker.mjs`: an allow-list of API paths, backend tokens
added server-side, POST only from the site's own origin, 1 KiB request bodies,
the same security headers. `https://<GKE_WEB_HOST>/grafana/` is Grafana with its
own admin login. nginx checks the allow-list and Origin before the login, so an
anonymous request to a control path gets 404/403 instead of 401; none reaches
the API (`tests/integration/test_web_gateway.py`).

The simulator starts paused; **Bật mô phỏng** on the site (or a POST to
`/api/simulation`) enables it. It runs the profile `SIM_PROFILE` in real
time from `SIM_START_DATE`.

## Second set of tables (`LAKEHOUSE=next`)

On 2026-12-12 the cluster moved from the uniform synthetic batch to the history built on real
admissions (`docs/data-model.md`). The new tables were built beside the old ones, in a second Iceberg
catalog on the same MinIO bucket (`infra/k8s/gke/iceberg-next.yaml`, warehouse `s3://warehouse/next/`),
checked, and only then used. The old tables, stream checkpoint, simulator state (`daily.sqlite`) and
events (MongoDB collection `events_before_real`) were kept.

**Before the next `make gke-up` or other deploy of this cluster**, the private settings file needs:

```text
LAKEHOUSE=next
SIM_PROFILE=sao-paulo-v1
SIM_START_DATE=2026-12-13
SIM_TEMPLATES=s3a://warehouse/_reference/real_admissions/admissions
REALTIME_ICU_BEDS=1400
GOLD_AS_OF=2026-12-12T17:00:00Z
GOLD_BEDS_PER_1000_PATIENTS=
GOLD_BED_CAPACITIES=ICU=1400,EMERGENCY=700,CARDIOLOGY=330,INTERNAL_MEDICINE=1850,SURGERY=1450
```

Without them a deploy points the jobs, Trino and the simulator back at the old data.

Measured on 2026-12-12 (4 to 6 nodes shared with the live stack):

| Step | Duration | Result |
|---|---|---|
| Generate 102 shards and load Bronze | 20 min | 42,371,797 rows, 2025-01-01 to 2026-12-12 |
| Silver (2 executors of 2 GB) | 4,194 s | 4,095,116 visits, 11,139,897 labs, 12,292,730 vitals, 8,190,535 medications, 2,905,686 bed events |
| Gold | 110 s | 711 days, none missing |
| `spark/batch/check_history.py` | 3 min | PASS: 553,922 admissions, 555,019 expected before quarantine; months, weekdays and the share of stays over 3 days per ward within 5 % of the source |
| Long-stay model | 181 s | AUC 0.834, baseline 0.701 (`docs/ml.md`) |
| Switch to the first live event | about 10 min | 4,061 open visits handed over, all with a bed |

Mean bed use per ward: ICU 85 %, internal medicine 80 %, cardiology 77 %, surgery 70 %, emergency 47 %.
The capacities are the team's choice to fit the real number of patients in bed.

## Nightly recompute

`spark/batch/nightly_recompute.py` rebuilds the stream part of Silver
(`_source = 'stream'`) from `bronze.stream_events_raw` up to 00:00 UTC, then
batch Gold with that cutoff, then the long-stay model, in one Spark session.
Last, it merges the small files the stream wrote during the day (about one
file per micro-batch) in the tables the stream only appends to:
`bronze.stream_events_raw`, `bronze.stream_events_quarantine`,
`silver.realtime_events`, `silver.realtime_rejected`. The stream keeps running;
each rewrite commit is checked against its parent snapshot (same rows and
checksum). `silver.realtime_encounters` is updated in place by the stream, so it
still needs `make gke-compact` with the stream stopped. `--skip-compact` skips
this step; `make gke-compact-live` runs it alone.

A period of more than seven days without a single visit, lab result or bed event
means no data was loaded for it. Gold leaves those days out (here 2 September to
4 December 2026, between the generated batch and the live stream) instead of
writing zeros, and a visit still open when the records stop holds no bed afterwards.
The log line `periods_without_records` lists them.

Do not run Trino's `ALTER TABLE ... EXECUTE optimize` on these tables: it writes
Parquet encodings (`DELTA_LENGTH_BYTE_ARRAY`) that Iceberg's vectorized Spark
reader rejects. The compaction step reads row by row, so it can rewrite such files,
but it skips a day that has only one file; `compact_tables.py --live --rewrite-all
--table <table>` rewrites those too.

The first run after this change also labels every existing Silver row
`_source = 'batch'` (one copy-on-write UPDATE per table; all Silver is
rewritten once, and the old files stay until snapshot expiry). Run it once by
hand and watch it before installing the schedule:

```bash
make gke-nightly             # one run now (cutoff 00:00 UTC today), then the Trino views
make gke-schedule-nightly    # ScheduledSparkApplication nightly-recompute, 01:17 UTC daily
kubectl -n hospital-lake get scheduledsparkapplication,sparkapplication
```

The driver logs one JSON line per step (`job=nightly_recompute`, `step`,
`duration_seconds`, rows per entity, handed-over visits, Gold rows, model run).

Measured on 2026-12-12 (first run on GKE, image `spark:662ccb5`, 4 default-pool
nodes shared with the live stack, 2 executors of 1 GB, cutoff
2026-12-12T00:00Z, raw stream table of about 256k events):

| Step | Duration | Result |
|---|---|---|
| Silver stream part, including the one-time `batch` labelling of the existing ~166M Silver rows | 3,643 s | 53,175 stream encounters (46 quarantined), 50,193 patients, 18,918 labs, 16,436 bed events, 1,231 medications, 54,915 vitals; 44 handed-over visits replaced their batch row |
| Batch Gold, `--as-of` the cutoff | 609 s | 3,550 department-day rows; daily rows end 2026-12-11, `department_daily_unified` switches to live on 2026-12-12 |
| Long-stay model | 526 s | model run `988333491bdb`, 1,580 stream visits in the test split |
| Whole job | 4,828 s (80.5 min) | `COMPLETED`; one executor shuffle fetch failure during the model step was retried by Spark |

The per-entity writes took 39–70 s each. Later runs skip the labelling (table
property `hospital.source-labelled`). After the run: no encounter id appears in
both parts, and every Silver row has a `_source`.

A second run the same day (image `spark:61eacb5`, same cutoff, no labelling)
took 2,494 s for Silver, 585 s for Gold and 286 s for the model, so the
labelling was only part of the first Silver step. That run's compact step failed
on files written by Trino's `OPTIMIZE` (see above). After the fix,
`compact_tables.py --live` ran alone with the stream running (image
`spark:df490cc`, 2 executors of 1 GB), and both rewrites matched their parent
snapshot:

| Table | Data files before → after | Duration |
|---|---|---|
| `bronze.stream_events_raw` | 2,976 → 97 (96 appended by the stream meanwhile) | 364 s |
| `silver.realtime_events` | 310 → 9 | 42 s |

A full nightly run that starts from compacted tables has not been measured yet.

## Node upgrades

GKE upgrades the nodes by itself (release channel `regular`) and then moves every pod. On
2026-12-12 this happened from 09:39 to 09:58 UTC, in working hours: the stream restarted once,
one micro-batch of 4 events missed MongoDB (`mongo-backfill` then added 6 documents), and a Gold
run lost its connection to the Iceberg catalog and had to run again. No event was
lost: 539,848 Kafka offsets against 539,720 rows in Bronze and 128 in the quarantine. Since then a daily maintenance window, 19:00-23:00 UTC (02:00-06:00 in
Vietnam), keeps routine upgrades out of the day. Google may still act outside it for urgent
security fixes.

## Telegram ops bot

`ops/telegram_bot/` runs as the Deployment `ops-bot`. It sends one Telegram message when a
part of the system breaks and one when it works again, and offers a button that restarts that
part. `/status` lists every part. Since 2026-12-13 it watches `claims-stream` and `claims-fold-daily`
([stays.md](stays.md)); a CronJob that is suspended is not reported. What it watches and what each button does:
[design](superpowers/specs/2026-12-12-telegram-ops-bot-design.md).

1. In Telegram, send `/newbot` to `@BotFather`. The username must end in `bot`.
2. Write `results/gke/telegram.env` (gitignored, never commit it):

   ```env
   TELEGRAM_BOT_TOKEN=<token from BotFather>
   TELEGRAM_ALLOWED_USER_IDS=<your numeric Telegram ID; several: 111,222>
   ```

   If you do not know your ID, put `0` there, install, and send the bot any message: it
   answers with your ID. Then put it in the file and install again.
3. `make gke-ops-bot`, then press Start in the chat with the bot. Telegram does not let a bot
   write first.

Only the listed IDs can read the status or press a button. The bot has no access to Kubernetes
Secrets and cannot delete anything; admission policies in `infra/k8s/gke/ops-bot.yaml` let it
change only the restart annotation and run only copies of the CronJob `iceberg-maintenance`. Kafka, MinIO,
MongoDB, ClickHouse and the Iceberg catalog are reported without a button.

Limits: the bot runs in the cluster, so it is silent when the whole cluster is down, and it
does not watch free disk space.

## Measured on 2026-12-05 (evidence in `artifacts/gke/`)

| Run | Result |
|---|---|
| `make gke-smoke` (realtime gate, distributed stack) | PASS: live panels, discharge back to baseline, every sent event once in Bronze/quarantine, Silver drops duplicates/late events (`realtime-smoke.txt`) |
| `make gke-batch K8S_PATIENTS=10000 K8S_EXECUTORS=4` | PASS, 357,913 input rows, 892 s end to end. This includes waiting for the autoscaler to add a fifth node for the pending executors and single-threaded data generation on the driver; it is not a throughput benchmark (`batch-10k.jsonl`) |
| `make gke-node-failure` at 50 events/s | Script result **FAIL** (5/6): its unbounded coverage query also counted later website-simulator events. Re-check of the experiment's `[start, end)` window: **PASS**, every event once (`node-failure.json`, field `recheck`) |

Node failure, in detail: the victim VM ran a Kafka broker, a MinIO drive, a
Spark executor and Grafana. `gcloud compute instances delete` took 112 s.
In the 8 degraded samples between 112 s and 280 s after the delete (the VM
was gone until ≈ 210 s, then its MinIO drive, broker and executor restarted;
meanwhile 3/4 drives, 2/3 brokers and 1 executor served):

- Kafka kept accepting writes (acks=all, min ISR 2): 8,421 offsets in the
  samples after the outage was first observed (14,537 including the first
  sample, which also covers the 112 s `gcloud` delete call);
- MinIO never lost write quorum;
- the stream committed 9 more serving micro-batches.

The managed instance group recreated the VM; 302 s after the delete every
MinIO drive, broker and executor was Ready again. All 16,797 events written
during the experiment are in Bronze exactly once, and the Silver census
(418 current patients, 45 in ICU) equals ClickHouse.

The script's own verdict for that run is FAIL: its coverage query had no
upper bound and also counted offsets written after the experiment by the
website simulator, which shares `hospital.events`. The query now bounds the
window to `[start, end)` (`coverage_sql(..., end)`). Re-running it by hand on
that run's window passes; the JSON keeps the script output unchanged and the
re-check in a separate `recheck` field. A fresh `make gke-node-failure` would
use the bounded query directly.

This shows the replicated layers survive the loss of one machine. It does not
show high availability for the single-replica services listed above, and one
run at 50 events/s is not a throughput limit.

### Iceberg maintenance on GKE

The `iceberg-maintenance` CronJob (every 6 h) ran once by hand: 23 tables,
0 failures, 282 s. Nothing was expired yet because every snapshot was younger
than 24 h, but the measurement shows the growth it targets:
`silver.realtime_encounters` held 0.7 MB across 128 snapshots for 0.1 MB of
live data. With `fs.s3.impl` mapped to S3A, a
`--remove-orphans --dry-run` pass listed MinIO for two streaming tables
without error and found no orphan files; orphan removal stays off by default.

### Batch grid (`make gke-benchmark`, `batch-benchmark.json`)

Each cell starts from empty batch tables (`--reset-batch-tables`; realtime and
live tables are untouched), generates `K8S_PATIENTS` patients on the driver,
uploads them to the MinIO landing zone and runs Bronze → Silver → Gold with
the given executors (1 core each, 500m CPU request, on shared `e2-standard-2`
nodes). One run per cell, so run-to-run variance is unknown.

| Patients | Executors | Input rows | Total s | Generate | Landing | Bronze | Silver | Gold | Spark rows/s | Nodes before → after |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 10,000 | 2 | 357,913 | 890 | 7 | 38 | 188 | 621 | 36 | 424 | 4 → 4 |
| 10,000 | 4 | 357,913 | 794 | 7 | 50 | 233 | 465 | 39 | 486 | 4 → 5 |
| 30,000 | 2 | 1,067,029 | 947 | 20 | 36 | 177 | 669 | 45 | 1,197 | 5 → 4 |
| 30,000 | 4 | 1,067,029 | 859 | 21 | 53 | 215 | 529 | 41 | 1,359 | 4 → 5 |

Spark rows/s = input rows / (Bronze + Silver + Gold seconds).

- Silver dominates every cell. Going from 2 to 4 executors cut Silver by
  21–25 %, but Bronze got slower, so the total fell by about 10 %. In both
  4-executor cells the autoscaler added a fifth node while executors waited
  for room, which is part of that time.
- Three times the data took only about 7 % longer (890 → 947 s with 2
  executors). Per-table Iceberg commits and job scheduling are a large fixed
  cost at this size, so these numbers are not a linear scaling curve, and
  larger sizes (100k+ patients) were not run.
- Data generation on the driver is single-threaded but small (7–21 s).
