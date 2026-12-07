# Command cheat sheet

Every command is `make ...`, run from the repository folder. No other setup is
needed. Website steps (click by click) are in [demo-guide.md](demo-guide.md).

## Start / stop

| Task | Command |
|---|---|
| What is running? | `make gke-status` (or just the pods: `make gke-pods`) |
| Turn the whole cluster off (data kept) | `make gke-pause` |
| Turn it back on | `make gke-resume` then `make gke-stream` |
| Check everything works | `make gke-smoke` |
| Stop one service | `make gke-scale SERVICE=trino REPLICAS=0` |
| Start it again | `make gke-scale SERVICE=trino REPLICAS=1` (`web` normally runs 2) |
| Stop / start the stream job | `make gke-stop-stream` / `make gke-stream` |

`SERVICE` can be `trino`, `grafana`, `prometheus`, `hospital-api`, `web` or
`clickhouse`. Do not scale MinIO: its four pods form one storage set.

## Add a machine

| Task | Command |
|---|---|
| See the machines | `make gke-nodes` |
| Go to 5 machines | `make gke-resize NODES=5` |
| Back to 4 | `make gke-resize NODES=4` |

The cluster also adds machines by itself (up to 6) when pods do not fit, and
removes idle ones down to 4, so a manual resize to 5 may not stay.

## Run each part by hand

| Task | Command |
|---|---|
| Batch: generate → Bronze → Silver → Gold | `make gke-batch K8S_PATIENTS=10000` |
| Batch with more Spark executors | `make gke-batch K8S_PATIENTS=10000 K8S_EXECUTORS=4` |
| Stream with more executors | `make gke-stream K8S_EXECUTORS=4` |
| Copy past stream events to MongoDB (safe to rerun) | `make gke-mongo-backfill` |
| Send load to Kafka (events/s) | `make gke-produce K8S_RATE=200` |
| Stop the load | `make gke-stop-producer` |
| SQL on the lakehouse (Trino) | `make gke-trino` |
| SQL on ClickHouse | `make gke-clickhouse` |
| Kafka topics | `make gke-kafka-topics` |
| Read 3 Kafka events | `make gke-kafka-read` (bad events: `make gke-kafka-read TOPIC=hospital.dlq`) |
| Logs of a pod | `make gke-logs POD=hospital-stream-driver` |
| Run the hourly Gold job now | `make gke-gold-now` |

Inside `make gke-trino`, for example (type `quit` to leave):

```sql
SELECT count(*) FROM iceberg.bronze.patients_raw;
SELECT * FROM iceberg.bronze."patients_raw$snapshots";            -- table history
SELECT count(*) FROM iceberg.bronze.patients_raw FOR VERSION AS OF <snapshot_id>;   -- time travel
```

Web consoles on your machine (keep the command running, Ctrl+C to stop):

| Open | Command | Then browse |
|---|---|---|
| Grafana | `make gke-grafana` | http://localhost:3000/grafana/ (also `/grafana/` on the website) |
| Prometheus | `make gke-prometheus` | http://localhost:9090 |
| Spark streaming UI | `make gke-spark-ui` | http://localhost:4040 |
| MinIO console | `make gke-minio-ui` | http://localhost:9001 |

Logins are in `results/gke/gke.env` (`GRAFANA_ADMIN_*`, `MINIO_*`).

## Failure and scaling scenarios

Open a second terminal with `make gke-watch` to see pods stop and come back
(Ctrl+C to stop watching).

| Scenario | Command | What happens |
|---|---|---|
| Kill a Spark executor | `make gke-kill-executor` | a new executor starts, the stream continues |
| Kill the stream driver | `make gke-kill-driver` | the job restarts from its checkpoint; `event_id` deduplication prevents double counting |
| Kill a Kafka broker | `make gke-kill-broker` | the other 2 brokers keep accepting events |
| Kill a MinIO drive | `make gke-kill-minio` | storage keeps working on 3 of 4 drives |
| Restart ClickHouse | `make gke-kill-clickhouse` | comes back with the same data |
| Heavy load | `make gke-produce K8S_RATE=300` | Kafka backlog rises on the website Streaming page |
| Then scale out | `make gke-stream K8S_EXECUTORS=4` | the stream restarts with 4 executors; watch whether the backlog shrinks (not measured at this rate) |

Losing a whole machine was measured once (report section 8.4); it takes several
minutes, so it is not part of the live demo.

## If something is wrong

| You see | Run |
|---|---|
| A pod stuck in `Pending` or restarting | `make gke-logs POD=<name>`; usually not enough CPU: wait or stop an unused service |
| The website shows old numbers | `make gke-status` → if `hospital-stream` is missing: `make gke-stream`; if it is `FAILED`: `make gke-stop-stream` then `make gke-stream` |
| Commands ask for a Google login | `gcloud auth login` |
