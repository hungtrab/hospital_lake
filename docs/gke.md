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
| Images | `kind load` | pushed to Artifact Registry; project images use `imagePullPolicy: Always` |

`scripts/gke.py` holds everything GKE-specific (cluster lifecycle, image push,
manifest rendering); `scripts/k8s.py` calls it only for the `gke` target, so
the kind path is unchanged.

Still single-replica on GKE: ClickHouse, the Iceberg REST catalog (SQLite),
Trino coordinator, Grafana, Prometheus and the simulator API. Their volumes are
zonal persistent disks, so after a node loss they are rescheduled and reattach
their disk, but they are unavailable meanwhile.

## Deploy

```bash
# once: Google Cloud SDK with kubectl + gke-gcloud-auth-plugin, `gcloud auth login`
gcloud projects create <project-id> && gcloud billing projects link <project-id> --billing-account <id>
gcloud services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com --project <project-id>
gcloud artifacts repositories create hospital-lake --repository-format=docker --location=asia-southeast1 --project <project-id>
gcloud compute addresses create hospital-lake-web --global --project <project-id>   # note the IP

# private env file (mode 600, gitignored): GKE_PROJECT, GKE_WEB_HOST=<ip-with-dashes>.sslip.io,
# random MINIO_*/CLICKHOUSE_*/GRAFANA_ADMIN_PASSWORD/HOSPITAL_* values, SIM_START_DATE
make gke-up                      # GKE_ENV=results/gke/gke.env by default
make gke-stream                  # Structured Streaming, 2 executors
make gke-smoke                   # end-to-end realtime gate
make gke-batch K8S_PATIENTS=10000 K8S_EXECUTORS=4
make gke-node-failure            # deletes one VM under load (see below)
make gke-pause / make gke-resume # 0 nodes keeps disks, stops compute billing
make gke-delete CONFIRM=1        # removes the cluster and its disks
```

The kubeconfig and the Artifact Registry login are written under
`results/gke/`; `~/.kube` and `~/.docker` are not touched.

Trial projects have 12 vCPUs in total and 250 GB of SSD quota, hence
`e2-standard-2` nodes with standard boot disks.

## Website

`https://<GKE_WEB_HOST>/` asks for the `HOSPITAL_WEB_USER` login and serves the
same pages as the VPS. The gateway (`infra/deploy/nginx/`) applies the rules of
`dashboard/hospital/worker.mjs`: an allow-list of API paths, backend tokens
added server-side, POST only from the site's own origin, 1 KiB request bodies,
the same security headers. `https://<GKE_WEB_HOST>/grafana/` is Grafana with its
own admin login. nginx checks the allow-list and Origin before the login, so an
anonymous request to a control path gets 404/403 instead of 401; none reaches
the API (`tests/integration/test_web_gateway.py`).

The simulator starts paused; **Bật mô phỏng** on the site (or a POST to
`/api/simulation`) enables it. It replays the `bach-mai-v1` profile in real
time from `SIM_START_DATE`.
