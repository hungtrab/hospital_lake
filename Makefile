PYTHON ?= python3
CLINICAL_STATE_DIR ?= $(if $(strip $(CLINICAL_METRICS_STATE_DIR)),$(CLINICAL_METRICS_STATE_DIR),checkpoints/clinical-metrics)
CLINICAL_ARGS ?=
COMPOSE ?= $(shell if docker compose version >/dev/null 2>&1; then printf 'docker compose'; else printf 'docker-compose'; fi)

.PHONY: migrate-patient-identity kafka-recovery kafka-up kafka-stop kafka-topics kafka-smoke batch batch-silver batch-silver-docker batch-bronze batch-bronze-docker test-bronze test-stream-bronze help setup up down config minio-up minio-stop bootstrap-bucket bootstrap-bronze bronze-smoke week1-smoke week1-recovery smoke-minio test-minio test trino-config trino-up trino-stop trino-smoke verify-bronze gold gold-docker stream-bronze stream-bronze-docker stream-bronze-probe produce produce-dry-run query slides slides-explained stream-gate dashboard dashboard-build dashboard-smoke
.DEFAULT_GOAL := help
.PHONY: video-setup video-voice video-timeline video-preview video slides-report
.PHONY: quality-demo
.PHONY: quality-web
.PHONY: k8s-tools k8s-image k8s-up k8s-down k8s-status k8s-batch k8s-stream k8s-smoke k8s-produce k8s-stop-producer benchmark

K8S_PATIENTS ?= 1000
K8S_EXECUTORS ?= 2
K8S_RATE ?= 100
BENCH_RATE ?= 100
BENCH_DURATION ?= 1800
BENCH_RESTART_AT ?= 900

k8s-tools:
	$(PYTHON) -m scripts.k8s_tools

k8s-image:
	@test -f .env || cp .env.example .env  # Compose needs it to build; GKE secrets come from gke.env
	$(COMPOSE) build minio iceberg-rest
	docker build -f infra/docker/spark/Dockerfile -t hospital-lake/spark:completion .

k8s-up: k8s-tools k8s-image
	$(PYTHON) -m scripts.k8s deploy

# Distributed production deployment on Google Kubernetes Engine (docs/gke.md).
# GKE_ENV holds the project id, web host and generated secrets; keep it private.
GKE_ENV ?= results/gke/gke.env
GKE_K8S = HOSPITAL_K8S_TARGET=gke $(PYTHON) -m scripts.k8s --env-file $(GKE_ENV)
.PHONY: gke-env gke-setup gke-setup-check gke-up gke-status gke-batch gke-stream gke-mongo-backfill gke-compact gke-compact-live gke-gold gke-ml gke-schedule-nightly gke-nightly gke-ops-bot gke-smoke gke-produce gke-pause gke-resume gke-delete
# The deploy pushes local images, so build all five first (never push stale ones).
.PHONY: gke-images
gke-images: k8s-image
	docker build -f infra/deploy/api.Dockerfile -t hospital-lake/api:live .
	docker build -f infra/deploy/web.Dockerfile -t hospital-lake/web:gke .
gke-up: k8s-tools gke-images
	$(GKE_K8S) deploy
gke-setup-check:
	@test -f $(GKE_ENV) || { echo '$(GKE_ENV) is missing: run make gke-env PROJECT=... WEB_IP=... first'; exit 1; }
# One-time settings file with random secrets (scripts/gke_env.py); never overwrites.
gke-env:
	@test -n "$(PROJECT)" -a -n "$(WEB_IP)" || { echo 'usage: make gke-env PROJECT=<project-id> WEB_IP=<static-ip>'; exit 1; }
	$(PYTHON) -m scripts.gke_env --project $(PROJECT) --web-ip $(WEB_IP)
# Whole system from an empty project, in order (docs/gke.md, "One-command setup"):
# cluster and services, sample data through Bronze/Silver/Gold, Trino views,
# stream, event store, long-stay model, nightly schedule, ops bot if configured,
# then the end-to-end check. Every step can be rerun on its own.
gke-setup: gke-setup-check gke-up
	$(GKE_K8S) batch --patients $(K8S_PATIENTS) --executors $(K8S_EXECUTORS)
	$(GKE_K8S) views
	$(GKE_K8S) stream --executors $(K8S_EXECUTORS)
	$(GKE_K8S) mongo-backfill --executors $(K8S_EXECUTORS)
	$(GKE_K8S) ml --executors $(K8S_EXECUTORS)
	$(GKE_K8S) schedule-nightly --executors $(K8S_EXECUTORS)
	@if [ -f results/gke/telegram.env ]; then $(GKE_K8S) ops-bot; else echo "no results/gke/telegram.env: ops bot skipped"; fi
	$(GKE_K8S) smoke
gke-status:
	$(GKE_K8S) status
gke-batch:
	$(GKE_K8S) batch --patients $(K8S_PATIENTS) --executors $(K8S_EXECUTORS)
gke-stream:
	$(GKE_K8S) stream --executors $(K8S_EXECUTORS)
# Copy accepted stream events from Iceberg to the MongoDB event store (safe to rerun).
gke-mongo-backfill:
	$(GKE_K8S) mongo-backfill --executors $(K8S_EXECUTORS)
# Merge the small files of the streaming tables; stops the stream, then starts it again.
# T0 handover: one group of legacy (batch) open visits and patients goes to the
# live simulator (generators/stream_generator/handover.py). A rerun adds nothing.
gke-handover:
	$(GKE_K8S) handover
gke-compact:
	$(GKE_KUBECTL) delete sparkapplication hospital-stream --ignore-not-found --wait=true
	$(GKE_K8S) compact --executors $(K8S_EXECUTORS)
	$(GKE_K8S) stream --executors $(K8S_EXECUTORS)
# Merge the small files of the append-only stream tables; the stream keeps running.
gke-compact-live:
	$(GKE_K8S) compact-live --executors $(K8S_EXECUTORS)
# Recompute Gold from the existing Silver tables (no generation, no Bronze or
# Silver rewrite), then create the Trino views. Push the Spark image first.
gke-gold:
	$(GKE_K8S) gold --executors $(K8S_EXECUTORS)
# Long-stay MLP and its baseline on a hash sample of Silver (spark/ml/los_mlp.py).
gke-ml:
	$(GKE_K8S) ml --executors $(K8S_EXECUTORS)
# Nightly recompute (spark/batch/nightly_recompute.py): install the 01:17 UTC schedule, or run it once now.
gke-schedule-nightly:
	$(GKE_K8S) schedule-nightly --executors $(K8S_EXECUTORS)
gke-nightly:
	$(GKE_K8S) nightly --executors $(K8S_EXECUTORS)
# Dashboard on published stays (docs/stays.md): make gke-claims STEP=land|batch|model|stream|fold
.PHONY: gke-claims gke-claims-schedule
gke-claims:
	$(GKE_K8S) claims --step $(STEP) $(if $(IMAGE),--image $(IMAGE))
gke-claims-schedule:
	$(GKE_K8S) claims-schedule $(if $(IMAGE),--image $(IMAGE))
# Telegram ops bot; needs results/gke/telegram.env (docs/gke.md, "Telegram ops bot").
gke-ops-bot:
	$(GKE_K8S) ops-bot
gke-smoke:
	$(GKE_K8S) smoke
gke-produce:
	$(GKE_K8S) produce --rate $(K8S_RATE)
gke-pause:
	$(GKE_K8S) stop
gke-resume:
	$(GKE_K8S) resume
gke-delete:
	$(GKE_K8S) delete $(if $(filter 1,$(CONFIRM)),--yes)
# Deletes one VM under load and checks Kafka/MinIO/stream keep working (docs/gke.md).
# patients x executors grid with per-phase timings (results/gke/batch-benchmark.json).
GKE_BENCH_PATIENTS ?= 10000 30000
GKE_BENCH_EXECUTORS ?= 2 4
.PHONY: gke-benchmark
gke-benchmark:
	HOSPITAL_K8S_TARGET=gke $(PYTHON) -m scripts.gke_batch_benchmark --env-file $(GKE_ENV) --patients $(GKE_BENCH_PATIENTS) --executors $(GKE_BENCH_EXECUTORS) --reset-batch-tables

.PHONY: gke-node-failure
gke-node-failure:
	HOSPITAL_K8S_TARGET=gke $(PYTHON) -m scripts.gke_node_failure --env-file $(GKE_ENV) --rate $(K8S_RATE)

# One-line operator commands for the GKE demo (docs/cmd.md). No shell setup needed:
# kubectl/gcloud come from results/tools/bin and the Google Cloud SDK.
GKE_SH = PATH="$(CURDIR)/results/tools/bin:$(HOME)/google-cloud-sdk/bin:$$PATH" KUBECONFIG="$(CURDIR)/results/gke/kubeconfig"
GKE_KUBECTL = $(GKE_SH) kubectl -n hospital-lake
GKE_VAR = $(shell sed -n 's/^$(1)=//p' $(GKE_ENV))
GKE_POOL = $(call GKE_VAR,GKE_CLUSTER) --project $(call GKE_VAR,GKE_PROJECT) --zone $(call GKE_VAR,GKE_ZONE) --node-pool default-pool
NODES ?= 5
SERVICE ?= trino
REPLICAS ?= 1
POD ?= hospital-stream-driver
TOPIC ?= hospital.events
STREAM_EXECUTORS = -l sparkoperator.k8s.io/app-name=hospital-stream,spark-role=executor
.PHONY: gke-pods gke-nodes gke-watch gke-resize gke-scale gke-stop-stream gke-stop-producer gke-logs \
	gke-trino gke-clickhouse gke-kafka-topics gke-kafka-read gke-gold-now \
	gke-grafana gke-prometheus gke-spark-ui gke-minio-ui \
	gke-kill-executor gke-kill-driver gke-kill-broker gke-kill-minio gke-kill-clickhouse
gke-pods:
	$(GKE_KUBECTL) get pods -o wide
gke-nodes:
	$(GKE_SH) kubectl get nodes
gke-watch:
	$(GKE_KUBECTL) get pods -w
gke-resize:
	$(GKE_SH) gcloud container clusters resize $(GKE_POOL) --num-nodes $(NODES) --quiet
gke-scale:
	$(GKE_KUBECTL) scale $(if $(filter clickhouse minio iceberg-rest,$(SERVICE)),statefulset,deploy)/$(SERVICE) --replicas=$(REPLICAS)
gke-stop-stream:
	$(GKE_KUBECTL) delete sparkapplication hospital-stream --ignore-not-found
gke-stop-producer:
	$(GKE_K8S) stop-producer
gke-logs:
	$(GKE_KUBECTL) logs $(POD) --tail=50
gke-trino:
	$(GKE_KUBECTL) exec -it deploy/trino -- trino
gke-clickhouse:
	$(GKE_KUBECTL) exec -it clickhouse-0 -- clickhouse-client
gke-kafka-topics:
	$(GKE_KUBECTL) exec hospital-combined-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
gke-kafka-read:
	$(GKE_KUBECTL) exec hospital-combined-0 -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
	  --topic $(TOPIC) --from-beginning --max-messages 3 --timeout-ms 20000
gke-gold-now:
	$(GKE_KUBECTL) create job --from=cronjob/live-daily-gold gold-manual-$$(date +%s)
gke-grafana:
	$(GKE_KUBECTL) port-forward svc/grafana 3000:3000
gke-prometheus:
	$(GKE_KUBECTL) port-forward svc/prometheus 9090:9090
gke-spark-ui:
	$(GKE_KUBECTL) port-forward svc/hospital-stream-ui-svc 4040:4040
gke-minio-ui:
	$(GKE_KUBECTL) port-forward svc/minio 9001:9001
gke-kill-executor:
	$(GKE_KUBECTL) delete $$($(GKE_KUBECTL) get pods $(STREAM_EXECUTORS) -o name | head -1) --wait=false
gke-kill-driver:
	$(GKE_KUBECTL) delete pod hospital-stream-driver --wait=false
gke-kill-broker:
	$(GKE_KUBECTL) delete pod hospital-combined-1 --wait=false
gke-kill-minio:
	$(GKE_KUBECTL) delete pod minio-2 --wait=false
gke-kill-clickhouse:
	$(GKE_KUBECTL) delete pod clickhouse-0 --wait=false

k8s-down:
	$(PYTHON) -m scripts.k8s stop

k8s-status:
	$(PYTHON) -m scripts.k8s status

k8s-batch:
	$(PYTHON) -m scripts.k8s batch --patients $(K8S_PATIENTS) --executors $(K8S_EXECUTORS)

k8s-stream:
	$(PYTHON) -m scripts.k8s stream --executors $(K8S_EXECUTORS)

k8s-smoke:
	$(PYTHON) -m scripts.k8s smoke

k8s-produce:
	$(PYTHON) -m scripts.k8s produce --rate $(K8S_RATE)

k8s-stop-producer:
	$(PYTHON) -m scripts.k8s stop-producer

benchmark:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.realtime_benchmark --env-file "$(REALTIME_ENV)" --rate $(BENCH_RATE) --duration $(BENCH_DURATION) --restart-at $(BENCH_RESTART_AT)

.PHONY: compact
# Expire snapshots older than ICEBERG_RETENTION_HOURS, keeping the last
# ICEBERG_RETAIN_LAST. Orphan-file removal is opt-in (MAINTAIN_ARGS=--remove-orphans);
# `make iceberg-maintain MAINTAIN_ARGS=--dry-run` only measures.
ICEBERG_RETENTION_HOURS ?= 24
ICEBERG_RETAIN_LAST ?= 5
ICEBERG_ORPHAN_HOURS ?= 72
MAINTAIN_ARGS ?=
.PHONY: iceberg-maintain
iceberg-maintain:
	$(COMPOSE) run --rm iceberg-maintenance --retention-hours $(ICEBERG_RETENTION_HOURS) --retain-last $(ICEBERG_RETAIN_LAST) --orphan-hours $(ICEBERG_ORPHAN_HOURS) $(MAINTAIN_ARGS)

# Delete unreferenced Iceberg metadata files over the S3 API (no S3A needed).
# Dry run by default; CLEANUP_ARGS=--delete removes them after the safety checks.
CLEANUP_ARGS ?=
.PHONY: iceberg-metadata-cleanup
iceberg-metadata-cleanup:
	$(COMPOSE) run --rm --no-deps --entrypoint python3 -e TRINO_URL=http://trino:8080 analytics -m scripts.iceberg_metadata_cleanup $(CLEANUP_ARGS)

COMPACT_TABLE ?= iceberg.bronze.stream_events_raw
compact:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.compact --table "$(COMPACT_TABLE)"

QUALITY_WEB_PORT ?= 8765

quality-web:
	$(PYTHON) -m dashboard.quality_manager.server --port "$(QUALITY_WEB_PORT)" --results "$(QUALITY_OUTPUT_DIR)"

QUALITY_OUTPUT_DIR ?= results/data-quality

quality-demo:
	$(PYTHON) -m scripts.data_quality_demo --output-dir "$(QUALITY_OUTPUT_DIR)"

VIDEO_PYTHON ?= python3
CLINICAL_STATE_DIR ?= $(if $(strip $(CLINICAL_METRICS_STATE_DIR)),$(CLINICAL_METRICS_STATE_DIR),checkpoints/clinical-metrics)
CLINICAL_ARGS ?=
VIDEO_CONCURRENCY ?= 2

help:
	@printf '%s\n' 'make stream-clinical PYTHON=.venv/bin/python  TV2 Kafka -> ICU/department/lab snapshots (persistent CLINICAL_STATE_DIR)' 'make test-clinical-stream  Exercise real local stream/checkpoint recovery' 'make test-clinical-kafka  Exercise live Kafka -> clinical metrics (start Kafka first)'
	@printf '%s\n' 'GKE demo (docs/cmd.md): make gke-status / gke-pods / gke-nodes / gke-pause / gke-resume / gke-stream / gke-smoke' 'make gke-scale SERVICE=trino REPLICAS=0  |  gke-resize NODES=5  |  gke-trino / gke-clickhouse / gke-kafka-read / gke-logs POD=...' 'make gke-grafana / gke-prometheus / gke-spark-ui / gke-minio-ui  |  gke-kill-executor / gke-kill-driver / gke-kill-broker / gke-kill-minio / gke-kill-clickhouse'
	@printf '%s\n' 'make clickhouse-up  Start aggregate serving tables and Grafana reader account' 'make test-clickhouse  Test Spark snapshots against a running disposable ClickHouse'
	@printf '%s\n' 'make realtime-up / realtime-smoke / realtime-recovery  Start and verify the full local realtime path' 'make monitoring  Start Prometheus for the local stream' 'make benchmark PYTHON=.venv/bin/python [BENCH_RATE=100 BENCH_DURATION=1800 BENCH_RESTART_AT=900]  Measure sustained workload and planned restart' 'make compact PYTHON=.venv/bin/python [COMPACT_TABLE=iceberg.bronze.stream_events_raw]  Measure Iceberg compaction; stop table writers first' 'make k8s-up / k8s-status / k8s-batch / k8s-stream / k8s-smoke  Isolated single-node kind profile; full integration validation pending' 'make k8s-down  Stop the kind node and preserve its data'
	@printf '%s\n' 'make quality-web PYTHON=.venv/bin/python [QUALITY_WEB_PORT=8765]  Open local quality reports, review notes and run the real batch demo from a browser'
	@printf '%s\n' 'make migrate-patient-identity  Add and backfill synthetic full_name/national_id on existing patient tables (run once per catalog)'
	@printf '%s\n' 'make quality-demo PYTHON=.venv/bin/python  Run synthetic dirty-data cases through real Silver/Gold; write isolated Parquet and before/after reports'
	@printf '%s\n' 'make slides-report  Build the minimal English Group 22 milestone report with default Beamer and pdfLaTeX'
	@printf '%s\n' 'make video-setup  Install the optional video toolchain' 'make video-voice VIDEO_PYTHON=<speech-environment-python>  Generate Northern narration' 'make video-timeline VIDEO_PYTHON=<speech-environment-python>  Align narration and captions' 'make video-preview  Type-check and render key video frames' 'make video [VIDEO_CONCURRENCY=2]  Render, normalize, verify and package the introduction'
	@printf '%s\n' 'make slides-explained  Build the Vietnamese beginner Beamer deck; open docs/hospitallake-explained.html for the offline interactive guide'
	@printf '%s\n' 'make kafka-topics  Safely create/validate Kafka topics' 'make kafka-recovery PYTHON=.venv/bin/python  Verify data/offset persistence after broker recreation'
	@printf '%s\n' 'make kafka-up  Start optional local KRaft broker and bootstrap topics' 'make kafka-smoke PYTHON=.venv/bin/python  Verify host/internal keyed produce-consume' 'make kafka-stop  Stop Kafka; preserve its data volume'
	@printf '%s\n' 'make batch-bronze BATCH_ID=demo-001 [INPUT_DIR=data/generated] [ENTITIES=patients]' 'make test-bronze Run local Spark/Iceberg ingestion checks'
	@printf '%s\n' 'make dashboard-build  Regenerate provisioned Grafana dashboard JSON' 'make dashboard  Start provisioned Grafana and Trino' 'make dashboard-smoke  Check provisioning and run Trino-backed panels through Grafana'
	@printf '%s\n' 'make batch-bronze-docker BATCH_ID=demo-001  Run ingestion with Compose Spark and a read-only INPUT_DIR mount'
	@printf '%s\n' 'make batch [PATIENTS=1000 SEED=42]  Full batch path: generate -> bootstrap Bronze -> ingest Bronze -> verify -> Silver -> Gold'
	@printf '%s\n' 'make batch-silver-docker [SILVER_ENTITIES="patients encounters"]  Rebuild Silver + quarantine from Bronze with Compose Spark (default: all entities)' 'make batch-silver PYTHON=.venv/bin/python  Same job with host PySpark (host-reachable endpoints required)'
	@printf '%s\n' 'make produce KAFKA_BOOTSTRAP_SERVERS=localhost:9092 [RATE=1000 DURATION=60]  Publish simulated hospital events to Kafka' 'make produce-dry-run [RATE=1000 MAX_EVENTS=20]  Print simulated events as JSON lines (no Kafka)'
	@printf '%s\n' 'make stream-bronze PYTHON=.venv/bin/python KAFKA_BOOTSTRAP_SERVERS=localhost:9092 CHECKPOINT_LOCATION=$$PWD/checkpoints/stream-bronze'
	@printf '%s\n' 'make kafka-up && make stream-bronze-docker  Run the Compose Structured Streaming reader with persistent checkpoint volume'
	@printf '%s\n' 'make bootstrap-bronze Create/validate six Bronze tables without rewriting data' 'make bronze-smoke PYTHON=.venv/bin/python  Validate Parquet/schema/S3/Trino/reruns in isolated tables'
	@printf '%s\n' 'make minio-up    Build/start MinIO and bootstrap warehouse bucket' 'make minio-stop  Stop MinIO while preserving data' 'make bootstrap-bucket  Rerun bucket bootstrap safely' 'make test-minio  Verify S3 object persistence after recreating MinIO' 'make week1-smoke Verify Spark → Iceberg → Trino' 'make week1-recovery Verify the same fixture after recreating storage/catalog containers'
	@printf '%s\n' 'make setup       Create .env and install Python dependencies' 'make generate-data PATIENTS=1000 SEED=42 [FORMAT=parquet|csv]' 'make verify-generated INPUT_DIR=data/generated' 'make validate-generator SCALES="10000 100000"'  'make config      Validate Compose configuration' 'make up          Start local services and wait for health checks' 'make down        Stop local services; preserve data volumes' 'make smoke-minio Verify MinIO readiness through its published port' 'make test        Run unit and verifier contract tests' 'make trino-config Validate Compose configuration' 'make trino-up    Start Trino and wait for readiness' 'make trino-stop  Stop Trino' 'make trino-smoke TABLE=iceberg.bronze.spark_smoke EXPECTED_ROWS=3' 'make verify-bronze BATCH_ID=<id> [ENTITIES="patients encounters ..."]' 'make gold        Submit Silver-to-Gold Spark batch job' 'make gold-docker Rebuild Gold from Silver in the Compose Spark image' 'make query       Run sql/trino/queries.sql through Trino; fail on errors or empty results' 'make stream-gate [GATE_RATE=1000 GATE_DURATION=600]  Week 4 gate: producer -> Kafka -> stream reader -> Bronze, all offsets exactly once'

setup:
	@test -f .env || cp .env.example .env
	$(PYTHON) -m pip install -r requirements-spark.txt

config:
	$(COMPOSE) config --quiet

up:
	$(COMPOSE) up -d --build --wait --wait-timeout 180

minio-up:
	$(COMPOSE) up -d --build --wait --wait-timeout 90 minio
	$(COMPOSE) run --rm --no-deps minio-init

minio-stop:
	$(COMPOSE) stop minio

bootstrap-bucket:
	$(COMPOSE) run --rm --no-deps minio-init

test-minio:
	RUN_LIVE_TESTS=1 COMPOSE="$(COMPOSE)" $(PYTHON) -m unittest discover -s tests/integration -p test_minio.py -v

week1-smoke:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.lakehouse_smoke

week1-recovery:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.lakehouse_smoke --restart

migrate-patient-identity:
	$(COMPOSE) run --rm --no-deps patient-identity-migration

bootstrap-bronze:
	$(COMPOSE) run --rm --no-deps bronze-bootstrap

bronze-smoke:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.bronze_smoke

down:
	$(COMPOSE) down

smoke-minio:
	$(COMPOSE) exec -T minio sh -c 'curl --fail --silent --show-error http://localhost:9000/minio/health/ready'
	@address=$$($(COMPOSE) port minio 9000) && test -n "$$address" && curl --fail --silent --show-error --max-time 10 "http://$$address/minio/health/ready"
	@printf '%s\n' 'PASS: MinIO readiness checks succeeded inside the container and through the published port.'

# Spark workers must use the same interpreter as the driver (local Spark in the tests).
test:
	PYSPARK_PYTHON=$$(command -v $(PYTHON)) PYSPARK_DRIVER_PYTHON=$$(command -v $(PYTHON)) $(PYTHON) -m pytest tests/unit tests/integration -q

trino-config:
	$(COMPOSE) config --quiet

trino-up:
	$(COMPOSE) up -d --wait trino

trino-stop:
	$(COMPOSE) stop trino

trino-smoke:
	COMPOSE="$(COMPOSE)" $(PYTHON) scripts/trino_smoke.py --compose --check-stack --table "$(TABLE)" --expected-rows "$(EXPECTED_ROWS)"

dashboard-build:
	$(PYTHON) -m dashboard.grafana.build_dashboards

dashboard:
	$(COMPOSE) up -d --wait grafana

dashboard-smoke:
	$(PYTHON) scripts/grafana_smoke.py

.PHONY: realtime-up stream realtime-stop realtime-smoke realtime-recovery monitoring
REALTIME_ENV ?= .env
realtime-smoke:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.realtime_smoke --env-file "$(REALTIME_ENV)"

realtime-recovery:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.realtime_smoke --env-file "$(REALTIME_ENV)" --restart

monitoring:
	$(COMPOSE) --profile monitoring up -d --wait prometheus
	$(COMPOSE) restart grafana

realtime-up:
	$(COMPOSE) --profile kafka --profile realtime up -d --wait kafka clickhouse
	$(MAKE) kafka-topics
	$(COMPOSE) --profile kafka --profile realtime run --rm clickhouse-init

stream:
	$(COMPOSE) --profile kafka --profile realtime up -d stream

realtime-stop:
	$(COMPOSE) --profile kafka --profile realtime stop stream

ENTITIES ?= patients encounters lab_results medications vitals bed_events
INPUT_DIR ?= data/generated

verify-bronze:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.verify_bronze --compose --input-dir "$(INPUT_DIR)" --batch-id "$(BATCH_ID)" --entities $(ENTITIES)

gold:
	$(PYTHON) -m scripts.run_gold

# Trino views over Gold (sql/trino/views.sql: the Lambda serving view).
.PHONY: trino-views
trino-views:
	$(COMPOSE) exec -T trino trino < sql/trino/views.sql

# Historical Silver/Gold queries through Trino; fails on any error or empty result.
query: trino-views
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.run_queries --compose

# Full Gold overwrite from Silver inside the Compose Spark image (GOLD_* from .env).
gold-docker:
	$(COMPOSE) run --rm gold

# spark/analytics/: pivot + pandas UDAF Gold tables, and the bucketing
# (storage-partitioned join) experiment; reports land in results/spark/.
.PHONY: spark-advanced spark-bucketing analytics-query
spark-advanced:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.spark_advanced gold
spark-bucketing:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.spark_advanced bucketing
analytics-query:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.run_queries --compose --sql sql/trino/analytics_queries.sql

# P3 Spark ML: train the length-of-stay pipeline on Silver, write Gold predictions.
.PHONY: ml ml-query
ml:
	$(COMPOSE) run --rm --build ml

ml-query:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.run_queries --compose --sql sql/trino/ml_queries.sql

# Long-stay MLP and its baseline (spark/ml/los_mlp.py) in Compose, after make batch.
GOLD_AS_OF ?= 2026-09-01T00:00:00Z
.PHONY: ml-mlp
ml-mlp:
	$(COMPOSE) run --rm --build analytics spark/ml/los_mlp.py --as-of $(GOLD_AS_OF)

# Week 4 integration gate; start `make stream-bronze-docker` first.
GATE_RATE ?= 1000
GATE_DURATION ?= 600
stream-gate:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.stream_gate --compose --rate $(GATE_RATE) --duration $(GATE_DURATION)

stream-bronze-probe:
	$(PYTHON) -m scripts.stream_bronze_probe --compose --duration 300 --min-events 1

KAFKA_TOPICS ?= hospital.events
STARTING_OFFSETS ?= latest
CHECKPOINT_LOCATION ?= $(STREAM_CHECKPOINT_LOCATION)

stream-bronze:
	@test -n "$(KAFKA_BOOTSTRAP_SERVERS)" || (echo 'KAFKA_BOOTSTRAP_SERVERS is required' >&2; exit 2)
	@test -n "$(CHECKPOINT_LOCATION)" || (echo 'CHECKPOINT_LOCATION is required and must persist across restarts' >&2; exit 2)
	$(PYTHON) -m spark.streaming.kafka_to_bronze --bootstrap-servers "$(KAFKA_BOOTSTRAP_SERVERS)" --topics "$(KAFKA_TOPICS)" --starting-offsets "$(STARTING_OFFSETS)" --checkpoint-location "$(CHECKPOINT_LOCATION)"

STREAM_KAFKA_BOOTSTRAP_SERVERS ?= kafka:29092
STREAM_CHECKPOINT_LOCATION_DOCKER ?= /tmp/checkpoints/stream-bronze
stream-bronze-docker:
	STREAM_KAFKA_BOOTSTRAP_SERVERS="$(STREAM_KAFKA_BOOTSTRAP_SERVERS)" KAFKA_TOPICS="$(KAFKA_TOPICS)" KAFKA_STARTING_OFFSETS="$(STARTING_OFFSETS)" STREAM_CHECKPOINT_LOCATION_DOCKER="$(STREAM_CHECKPOINT_LOCATION_DOCKER)" $(COMPOSE) run --rm stream-bronze

test-stream-bronze:
	RUN_STREAM_BRONZE_TESTS=1 $(PYTHON) -m unittest discover -s tests/integration -p test_stream_bronze_iceberg.py -v

PATIENTS ?= 1000
SEED ?= 42
OUTPUT_DIR ?= data/generated
FORMAT ?= parquet

.PHONY: generate-data
generate-data:
	$(PYTHON) -m generators.batch_generator.generate --patients $(PATIENTS) --seed $(SEED) --output-dir "$(OUTPUT_DIR)" --format $(FORMAT)

SCALES ?= 10000 100000
GENERATOR_REPORT ?= results/generator-validation.json

.PHONY: verify-generated validate-generator
verify-generated:
	$(PYTHON) -m scripts.check_generator --input-dir "$(INPUT_DIR)"

validate-generator:
	$(PYTHON) -m scripts.check_generator --scales $(SCALES) --seed $(SEED) --report "$(GENERATOR_REPORT)"

batch-bronze:
	@test -n "$(BATCH_ID)" || (echo 'BATCH_ID is required' >&2; exit 2)
	$(PYTHON) -m spark.batch.ingest_bronze --input-dir "$(INPUT_DIR)" --batch-id "$(BATCH_ID)" --entities $(ENTITIES)

batch-bronze-docker:
	@test -n "$(BATCH_ID)" || (echo 'BATCH_ID is required' >&2; exit 2)
	BRONZE_INPUT_DIR="$(INPUT_DIR)" $(COMPOSE) run --rm bronze-ingest --input-dir /opt/hospital-input --batch-id "$(BATCH_ID)" --entities $(ENTITIES)

# Empty = every entity registered in spark/batch/bronze_to_silver.py.
SILVER_ENTITIES ?=
SILVER_ARGS = $(if $(strip $(SILVER_ENTITIES)),--entities $(SILVER_ENTITIES))

batch-silver:
	$(PYTHON) -m spark.batch.bronze_to_silver $(SILVER_ARGS)

batch-silver-docker:
	$(COMPOSE) run --rm silver-transform $(SILVER_ARGS)

# Same PATIENTS/SEED regenerate identical files, so the derived batch ID makes
# reruns skip committed Bronze tables; changed inputs need a new PIPELINE_BATCH_ID.
PIPELINE_BATCH_ID ?= synthetic-p$(PATIENTS)-s$(SEED)

batch:
	$(MAKE) generate-data OUTPUT_DIR="$(INPUT_DIR)"
	$(MAKE) bootstrap-bronze
	$(MAKE) batch-bronze-docker BATCH_ID="$(PIPELINE_BATCH_ID)"
	$(MAKE) verify-bronze BATCH_ID="$(PIPELINE_BATCH_ID)"
	$(MAKE) batch-silver-docker
	$(MAKE) gold-docker

RATE ?= 1000
DURATION ?= 60
MAX_EVENTS ?= 20

produce:
	@test -n "$(KAFKA_BOOTSTRAP_SERVERS)" || (echo 'KAFKA_BOOTSTRAP_SERVERS is required' >&2; exit 2)
	$(PYTHON) -m generators.stream_generator.producer --bootstrap-servers "$(KAFKA_BOOTSTRAP_SERVERS)" --topic "$(KAFKA_TOPICS)" --rate $(RATE) --duration $(DURATION)

produce-dry-run:
	$(PYTHON) -m generators.stream_generator.producer --dry-run --rate $(RATE) --max-events $(MAX_EVENTS)

test-bronze:
	RUN_BRONZE_TESTS=1 $(PYTHON) -m unittest discover -s tests/integration -p test_bronze_ingestion.py -v

# Explicit services avoid starting/rebuilding unrelated batch infrastructure.
kafka-up:
	$(COMPOSE) up -d --wait --wait-timeout 180 kafka
	$(MAKE) kafka-topics

kafka-topics:
	$(COMPOSE) run --rm --no-deps kafka-init

kafka-stop:
	$(COMPOSE) stop kafka

kafka-smoke:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.kafka_smoke

kafka-recovery:
	COMPOSE="$(COMPOSE)" $(PYTHON) -m scripts.kafka_smoke --restart

# Checkpoint 1 Beamer deck (TeX Live with xelatex, latexmk, Metropolis and Fira fonts).
slides:
	latexmk -xelatex -interaction=nonstopmode -outdir=results/slides docs/slides/checkpoint-1.tex

# Beginner companion; same XeLaTeX/Fira dependencies as the checkpoint deck.
slides-explained:
	latexmk -xelatex -halt-on-error -interaction=nonstopmode -outdir=results/slides docs/slides/hospitallake-explained.tex

# English milestone report: stock Beamer theme/fonts/colors, pdfLaTeX.
slides-report:
	latexmk -pdf -halt-on-error -interaction=nonstopmode -outdir=results/slides docs/slides/checkpoint-1-report-en.tex

# Optional presentation tooling; independent from the data pipeline.
video-setup:
	cd docs/video && npm ci --ignore-scripts --no-audit --no-fund

video-voice:
	$(VIDEO_PYTHON) docs/video/prepare.py voice

video-timeline:
	$(VIDEO_PYTHON) docs/video/prepare.py align

video-preview:
	cd docs/video && npm run check
	cd docs/video && npm run stills

video:
	cd docs/video && npm run check
	cd docs/video && VIDEO_CONCURRENCY=$(VIDEO_CONCURRENCY) npm run render
	$(PYTHON) docs/video/publish.py

# Persistent VPS demo. Credentials are supplied through an untracked env file.
LIVE_ENV ?= homecoming.env
LIVE_PROJECT ?= hospital-live
LIVE_COMPOSE = $(COMPOSE) -p $(LIVE_PROJECT) --env-file $(LIVE_ENV) -f docker-compose.yml -f infra/deploy/compose.live.yml --profile kafka --profile realtime --profile monitoring
.PHONY: live-up live-stop live-status live-check
live-up:
	$(LIVE_COMPOSE) up -d --no-build minio iceberg-rest trino kafka kafka-init clickhouse clickhouse-init stream grafana prometheus hospital-api live-batch tunnel
live-stop:
	$(LIVE_COMPOSE) stop
live-status:
	$(LIVE_COMPOSE) ps
live-check:
	$(PYTHON) -m scripts.live_gate --env-file $(LIVE_ENV) --project $(LIVE_PROJECT) --restart

.PHONY: k8s-recovery
k8s-recovery:
	$(PYTHON) -m scripts.k8s_recovery --rate $(K8S_RATE)

.PHONY: stream-clinical test-clinical-stream test-clinical-kafka test-silver-parts

# Silver batch/stream parts and live compaction on a local Iceberg catalog; each file needs its own JVM.
test-silver-parts:
	for test in tests/unit/test_bronze_to_silver_parts.py tests/unit/test_compact_live.py tests/unit/test_claims_stream_tables.py; do \
	  RUN_ICEBERG_TESTS=1 PYSPARK_PYTHON=$$(command -v $(PYTHON)) PYSPARK_DRIVER_PYTHON=$$(command -v $(PYTHON)) $(PYTHON) -m pytest $$test -q || exit 1; \
	done

stream-clinical:
	$(PYTHON) -m spark.streaming.clinical_metrics --state-dir "$(CLINICAL_STATE_DIR)" $(CLINICAL_ARGS)

test-clinical-stream:
	RUN_CLINICAL_STREAM_TESTS=1 $(PYTHON) -m pytest tests/integration/test_clinical_metrics_stream.py -q

test-clinical-kafka:
	RUN_CLINICAL_KAFKA_TESTS=1 $(PYTHON) -m pytest tests/integration/test_clinical_metrics_kafka.py -q

.PHONY: clickhouse-up test-clickhouse
clickhouse-up:
	$(COMPOSE) -p hospital-revision --project-directory . -f infra/docker/clickhouse/serving.yml --profile serving up -d --wait clickhouse

test-clickhouse:
	RUN_CLICKHOUSE_TESTS=1 $(PYTHON) -m pytest tests/integration/test_clickhouse_serving.py -q

.PHONY: k8s-observability-up
k8s-observability-up:
	$(PYTHON) scripts/deploy_observability_k8s.py

# Public MIMIC-IV Clinical Database Demo v2.2 (100 de-identified patients, ODbL, no
# credentials): download, map onto the batch source contract, run Bronze -> Silver -> Gold.
MIMIC_URL ?= https://physionet.org/files/mimic-iv-demo/2.2
MIMIC_RAW ?= data/raw/mimic-iv-demo
MIMIC_DIR ?= $(CURDIR)/data/generated/mimic-iv-demo
MIMIC_BATCH_ID ?= mimic-iv-demo-2-2
# MIMIC dates are shifted into 2110-2201; Gold needs an as-of after the last discharge.
MIMIC_GOLD_AS_OF ?= 2202-01-01T00:00:00Z
MIMIC_FILES = hosp/patients hosp/admissions hosp/transfers hosp/labevents hosp/prescriptions icu/chartevents

.PHONY: mimic-download mimic-convert mimic-batch
mimic-download:
	mkdir -p $(MIMIC_RAW)/hosp $(MIMIC_RAW)/icu
	for f in $(MIMIC_FILES); do test -s $(MIMIC_RAW)/$$f.csv.gz || curl -fL --retry 3 -o $(MIMIC_RAW)/$$f.csv.gz $(MIMIC_URL)/$$f.csv.gz || exit 1; done
	test -s $(MIMIC_RAW)/LICENSE.txt || curl -fL -o $(MIMIC_RAW)/LICENSE.txt $(MIMIC_URL)/LICENSE.txt

mimic-convert: mimic-download
	$(PYTHON) -m generators.mimic_demo.convert --input-dir $(MIMIC_RAW) --output-dir "$(MIMIC_DIR)"

mimic-batch: mimic-convert
	$(MAKE) bootstrap-bronze
	$(MAKE) batch-bronze-docker INPUT_DIR="$(MIMIC_DIR)" BATCH_ID="$(MIMIC_BATCH_ID)"
	$(MAKE) verify-bronze INPUT_DIR="$(MIMIC_DIR)" BATCH_ID="$(MIMIC_BATCH_ID)"
	$(MAKE) batch-silver-docker
	GOLD_AS_OF=$(MIMIC_GOLD_AS_OF) $(MAKE) gold-docker
