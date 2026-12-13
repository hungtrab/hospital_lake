# sitemap.md — Where Things Live in HospitalLake

> Navigation map for every agent and teammate.
> Read together with [`AGENTS.md`](./AGENTS.md) (how to work), [`plan.md`](./plan.md) (what to build) and [`works.md`](./works.md) (who builds what, when).
>
> Rule: **put code where this map says it belongs.** If you create a new directory or a new shared contract (table, topic, env var, Makefile target), update this file in the same PR.

---

## 1. Current state

Independent tools (19/11, implemented locally by TV1; no longer assigned to
TV2–TV4): `docs/independent-tasks.md` documents contracts and validation.
`generators/stream_generator/daily_schedule.py` generates daily arrival plans;
`data/samples/overnight_journey.json` + `scripts/verify_patient_journey.py`
provide an overnight fixture and observed-result comparator;
`sql/trino/department_week_comparison.sql` + `scripts/department_week_report.py`
run a portable weekly comparison against local CSV via SQLite (test only).
Each has a corresponding `tests/unit/test_*.py`; 19 tests pass locally.
TV1 retains integration adapters, web/API and VPS/Cloudflare deployment.
No Kafka/Spark/Trino/cloud acceptance gate is certified by these unit tests.

Realtime integration (16/11, local uncommitted work): `spark/streaming/realtime_aggregates.py`
validates payloads, deduplicates by event time, maintains Iceberg encounter state
and publishes aggregate snapshots through `spark/common/clickhouse.py`.
`sql/iceberg/create_realtime_tables.sql` and `sql/clickhouse/live_schema.sql` define
its contracts. `infra/docker/clickhouse/bootstrap.sh` provisions serving users.
`scripts/realtime_smoke.py`, `realtime_benchmark.py`, `realtime_maintenance.py`
provide known-event recovery, workload measurements and aggregate retention.
`spark/common/stream_metrics.py` exposes real Spark/Kafka progress to Prometheus;
Grafana's generated Pipeline Monitoring dashboard consumes those metrics.
See `docs/realtime.md` for commands and `progress.md` for measured status.

Kubernetes local profile: `infra/k8s/` holds kind, service/PVC, Strimzi and
SparkApplication manifests; `infra/helm/` pins operator values.
`infra/docker/spark/Dockerfile` packages the shared batch/stream code.
`scripts/k8s_tools.py` installs checksum-verified tools in ignored `results/`;
`scripts/k8s.py` deploys using an isolated kubeconfig (kind: single host); with
`HOSPITAL_K8S_TARGET=gke` it calls `scripts/gke.py` for the distributed Google
Kubernetes Engine deployment (`infra/k8s/gke/`, `make gke-*`, [docs/gke.md](docs/gke.md)).
`scripts/gke_node_failure.py` deletes one VM under load and checks recovery;
committed evidence lives in `artifacts/gke/`. The full core flow (deploy,
batch, stream, realtime smoke) has run end to end on GKE.
`spark/batch/run_pipeline.py` reuses the existing batch stages in one application.
`spark/batch/generate_distributed.py` generates large batches in parallel: one Spark task per
shard writes Parquet to the MinIO landing zone (`--shard-patients`, `--first-shard`, `--stop-after bronze`).
`spark/batch/compact_tables.py` and `scripts/compact.py` rewrite Iceberg data files
and compare row count/checksum before and after. `spark/batch/iceberg_maintenance.py`
(`make iceberg-maintain`) expires snapshots older than 24 h (keeping the last 5)
on every Bronze/Silver/Gold table and reports retained vs live bytes; the VPS
`live-batch` loop runs it every 6 successful Gold runs. `scripts/analyze_benchmark.py`
validates recorded workload evidence without changing the original summary.
`spark/common/trino.py` provides lightweight HTTP queries for probes.
`docs/kubernetes.md` records commands, storage/restart limits and unverified gates.

TV1's Week 1 generator has shared Arrow schemas (`schemas.py`), YAML config,
Parquet/CSV output, UTC timestamps, stable IDs and raw defects tracked in a manifest.
`make generate-data` defaults to Parquet; `FORMAT=csv` uses the same engine.
The CSV `generate(output_dir, patients, seed)` compatibility API emits clean data;
encounter/lab counts now vary, so consumers must use manifest counts. Use separate
directories for CSV and Parquet: the Bronze verifier requires exactly one source
format per entity. Generator tests cover both formats and source-ID compatibility.
TV2 provides MinIO source build, safe warehouse bucket bootstrap, persistent
SQLite-backed Iceberg REST Catalog, Trino dependencies and a Docker Spark smoke
profile. `week1-smoke` and `week1-recovery` check exact Spark/Trino rows and
container recreation; the live Week 1 recovery gate passed locally on 2026-10-12.
TV4 smoke checks remain available.
TV3's `spark/common/config.py` loads and validates shared Spark/Iceberg/MinIO environment settings; `tests/unit/test_spark_config.py` checks defaults, overrides, validation, and credential redaction. The Week 1 SparkSession setup is now shared in `spark/common/iceberg.py` and reused by fixtures/bootstrap; batch ingestion is implemented in `spark/batch/ingest_bronze.py`, with metadata and serial batch-ID retries. Unit contracts, structured failure logging (`tests/unit/test_bronze_logging.py`), session compatibility checks (`tests/unit/test_iceberg_session.py`) and real local Spark/Iceberg integration tests cover preservation, retry and failure behavior.
TV4's Week 3 `spark/batch/silver_to_gold.py` computes four Gold metrics from Silver; `scripts/run_gold.py` submits it with shared Spark configuration. Exact-value local Spark tests exist; `make query` runs 11 Silver/Gold Trino queries (`scripts/run_queries.py`) and fails on errors or empty results; `scripts/checkpoint_demo.sh` + `docs/demo-script.md` script the Checkpoint 1 demo. All six Silver entities are implemented; `make gold-docker` (Compose service `gold`) rebuilds Gold and is the last step of `make batch`.
TV4's Week 4 `spark/streaming/bronze_sink.py` writes validated Kafka micro-batches into Iceberg Bronze/quarantine; `scripts/stream_bronze_probe.py` checks progress over five minutes. TV3's reader runs in Compose (`make stream-bronze-docker`, internal listener `kafka:29092`, persistent checkpoint volume) and TV1's producer feeds it; live arrival and restart without lost or duplicate Kafka offsets were verified at 10–20 events/s, and `make stream-gate` (`scripts/stream_gate.py`) passed the Week 4 gate: 1000 events/s for 10 minutes, 600,000 messages in Bronze exactly once (reader ≈950 events/s on `local[1]`, so lag grew to 72k and cleared within ~103 s after the producer stopped; the reader later hit its 1.25 GiB container limit with ~660k Bronze rows most likely because each micro-batch MERGE scans the whole table (not yet profiled) — long-run stability not claimed).
TV2 Week 2 provides six Bronze DDL contracts, daily hidden partitions and an idempotent, drift-checking table bootstrap. `bronze-smoke` validates isolated Parquet fixtures, S3 metadata, Trino compatibility, raw preservation and reruns. Production Bronze ingestion is available through `make batch-bronze`; the live Week 2 integration gate passed on 2026-10-22 (see `next_step.md`).
"Planned files" below are the target names from `plan.md` §4 — create them with those exact names when you implement them.

---

TV2 Week 4 adds optional single-node KRaft Kafka, persistent data, safe topic
bootstrap and host/internal keyed transport/recreation checks. `make kafka-up`
starts only the Kafka profile. Spark Compose integration remains TV3 T3.2.

## 2. Top-level tree

```text
.
├── AGENTS.md            # agent operating contract (mandatory)
├── plan.md              # architecture / scope / milestones (source of truth)
├── works.md             # 9-week TV1–TV4 allocation + weekly gates
├── sitemap.md           # this file
├── next_step.md         # current sprint plan: per-TV tasks until Checkpoint 1 (26/10)
├── README.md            # project overview
├── .gitignore
│
├── docs/                # architecture, data model, demo script, benchmark report
├── data/                # local datasets (git-ignored except samples/)
├── generators/          # synthetic batch data + realtime event producer
├── spark/               # Spark batch + Structured Streaming jobs
├── sql/                 # Iceberg DDL, Trino queries, ClickHouse schema
├── dashboard/           # Grafana dashboards + provisioning; local quality manager
├── infra/               # docker-compose assets, K8s manifests, Helm values
├── ops/                 # telegram_bot/: alerts and restart buttons for the GKE deployment (TV4, docs/gke.md)
├── tests/               # unit / integration / e2e
└── scripts/             # bootstrap, reset, seed, demo, benchmark
```

Root command/config files (Milestone 0, `plan.md` §22):

| File | Purpose |
|---|---|
| `requirements-spark.txt` | Optional pinned PySpark 4.0.2 host runtime plus application dependencies; local Spark/Iceberg tests require Java 17+. `batch-bronze-docker` uses the existing Compose Spark image instead. |
| `requirements.txt`, `pyproject.toml` | Generator dependencies and pytest discovery for both pytest/unittest suites. |
| `Makefile` | `batch` runs the batch path end to end (generate → Bronze → verify → Silver → Gold via `gold-docker`); `batch-silver(-docker)` rebuilds Silver. Includes `batch-bronze` and `test-bronze` for ingestion/local integration. Week 2: `bootstrap-bronze`, `bronze-smoke`. Week 1 commands: `minio-up`, `minio-stop`, `bootstrap-bucket`, `test-minio`, `week1-smoke`, `week1-recovery`. `setup` installs dependencies; `generate-data` writes configurable Parquet/CSV; `test` runs both styles with pytest. `verify-generated` checks Parquet source contracts; `validate-generator` repeats 10k/100k generation and records deterministic hashes. Includes `verify-bronze`, `gold` (host Spark) and `gold-docker` (Compose) for TV4 batch validation and Gold, plus local and Trino targets. |
| `script.md` | English speaking script matched to the nine-slide Group 22 milestone report, including Parquet schema and an actual synthetic record; batch demo scope, with streaming not ready for demonstration. |
| `script-vi.md` | Vietnamese speaking script matching the same nine-slide Group 22 milestone report and batch-focused demo scope. |
| `.env.example` | Implemented Trino/MinIO/catalog settings plus `SPARK_MASTER` and `ICEBERG_WAREHOUSE`; synthetic-data local credentials shared by MinIO/Trino; `MINIO_IMAGE`, `MINIO_API_PORT`, `MINIO_CONSOLE_PORT`, `ICEBERG_REST_PORT` configure the local storage service. Endpoints use Compose service names. Makefile supports both Compose CLI forms via `COMPOSE`; Trino clients accept the `COMPOSE` override, which Make propagates. Never commit `.env`. |
| `docker-compose.yml` | Main provisions MinIO, `minio-init`, Iceberg REST, Trino and optional Spark/Bronze bootstrap/smoke, Silver, Gold, Kafka (`kafka` profile) and manually-run stream reader (`stream` profile) services on `hospital-lake`. `minio-data` persists objects, `iceberg-catalog` persists SQLite metadata, `spark-ivy` caches fixture connectors, and `stream-state` persists the streaming connector cache/checkpoint. `kafka-data` persists the broker log. The stream profile connects to Kafka's internal listener `kafka:29092`. |

---

## 3. Directory reference

Legend — **Layer**: Lambda layer the code belongs to (Batch / Speed / Serving / Infra / Shared). **TV**: teammate who touches it most per `works.md` §8 (not exclusive ownership). **Wk**: week it is first implemented.

### 3.1 `docs/`

| Planned file | Content | Wk |
|---|---|---|
| `architecture.md` | Lambda batch/speed/serving topology, component status, current Bronze/Silver/stream paths, repository map, and planned Kubernetes deployment; distinguishes runnable pieces from pending integration gates | 1–6 |
| `data-model.md` | Implemented six-entity source contracts, migration, raw defect semantics and local 10k/100k measurements; Bronze and all six Silver contracts; Gold checkpoint integration remains pending | 1–3 |
| `data-cleaning.md` | Vietnamese dirty-data scenarios, method comparison and primary Spark references, implemented normalization policy, local demo commands and limits | 3, hardening |
| `slides/checkpoint-1.tex` | Checkpoint 1 Beamer deck (Vietnamese, measured numbers); `make slides` builds `results/slides/checkpoint-1.pdf` with xelatex | 4 |
| `slides/checkpoint-1-report-en.tex` | Minimal English Group 22 milestone report using stock Beamer theme/fonts/colors; `make slides-report` builds `results/slides/checkpoint-1-report-en.pdf` with pdfLaTeX/latexmk. Nine slides focus on batch, six Parquet filenames, encounter schema and an actual synthetic record; streaming marked not ready for demo. No location line, stream-results slide, source footnotes, references or demo-command slide; speaking script in root `script.md`. | 4 |
| `hospitallake-explained.html` | Offline Vietnamese beginner guide: hospital example, six entities, batch/stream, interactive teaching fixtures for medallion layers and queue/quarantine, architecture, measured checkpoint status and glossary. Open directly in a browser; examples are explicitly separate from live pipeline results. | 4 |
| `slides/hospitallake-explained.tex` | Beginner Beamer companion: 9 main slides + references, plain-language roles and dated evidence, source speaker notes; `make slides-explained` builds `results/slides/hospitallake-explained.pdf` with the existing XeLaTeX/Fira toolchain. | 4 |
| `video/` | Optional standalone Remotion/GSAP introduction, Vietnamese beginner narration (`content.json`), VieNeu-TTS/Whisper preparation, frame-synchronized visuals and FFmpeg publishing/verification. Fonts/source are versioned; audio, timeline, node_modules and video outputs are generated. See `video/README.md`; pipeline outputs live in ignored `results/video/`. | 4 |
| `demo-script.md` | Implemented for Checkpoint 1: demo steps, exact commands and measured expected output; extended to the final demo (`plan.md` §28) | 4, 9 |
| `demo-guide.md` | Final demo operator guide: hosting on GKE, what each Kubernetes object does, start/pause/resume/delete, the website pages, troubleshooting, measured data size | 9 |
| `cmd.md` | `make gke-*` cheat sheet: start/stop, add a node, each service by hand, failure and scaling scenarios, troubleshooting | 9 |
| `benchmark.md` | Raw measurements + interpretation | 8 |
| `report/`, `slides/final/` | Final LaTeX report and HUST Beamer slides (English); TikZ/PGFPlots figures in `report/figures/` (plot data from `artifacts/gke/`) | 9 |
| `guide/` | Vietnamese teammate guide: data flow, website walkthrough with annotated screenshots (`guide/images/`, from `scripts/guide_screenshots.cjs`), report/slide/website review forms | 9 |

Docs describe **what exists**, never planned-but-unbuilt features (`AGENTS.md` §38).

### 3.2 `data/` — Shared

| Path | Content | In git? |
|---|---|---|
| `raw/` | Raw input files (e.g. optional MIMIC extracts) | No |
| `generated/` | Output of `generators/batch_generator` (Parquet) | No |
| `samples/` | Tiny fixture files for tests/docs (incl. intentional bad/duplicate rows) | Yes |

`samples/dirty_scenarios.json`: 36 deterministic batch quality scenarios with
raw overrides and separate expected outcomes, covering all six entities.

### 3.3 `generators/` — Batch + Speed input · TV1 (TV2 for load profiles)

| Path | Planned files | Responsibility | Wk |
|---|---|---|---|
| `batch_generator/` | `generate.py`, `config.yaml`, `schemas.py` | Synthetic patients, encounters, labs, medications, vitals, bed_events → Parquet. Deterministic seed, configurable scale (1k → 1M). | 1–2 |
| `identity.py` | `identity.py` | Deterministic synthetic Vietnamese name and fake citizen ID (province code `000`) from a patient ID; used by batch, stream, MIMIC import and the website. Existing tables: `make migrate-patient-identity` (`sql/iceberg/migrations/`, `scripts/migrate_patient_identity.py`). | 9 |
| `mimic_demo/` | `convert.py`, `replay.py` | Real public data: maps the MIMIC-IV Clinical Database Demo (ODbL) onto the six batch entities (`make mimic-download mimic-convert mimic-batch`) and replays it into Kafka as hospital events. Tests: `tests/unit/test_mimic_demo_convert.py`. Doc: `docs/mimic.md`. | 9 |
| `stream_generator/` | `producer.py`, `event_models.py`, `config.yaml` | **Implemented (TV1, W4).** Deterministic journey simulator (no patient has two open encounters) + Kafka producer: shared envelope accepted by `spark/streaming/kafka_reader.py`, `--rate`, key = `patient_id`, configurable late (> 10 min watermark) / duplicate / invalid events. `make produce`, `make produce-dry-run`. Uses `kafka-python`. | 4, 7 |

Batch source contract: `patients`, `encounters`, `lab_results` files use the
fields in `plan.md` §5, with typed UTC timestamps in Parquet and ISO UTC strings
in CSV; IDs are P/E/L-prefixed zero-padded strings. `_manifest.json` contains
`config`, `format`, `row_counts`, `injected_defects`. Week 2 `medications` is implemented with fields from `plan.md` §5 and
`M<encounter-number>-<order-number>` IDs; count is configured by
`medications_per_encounter`. `vitals` uses `V<encounter-number>-<sample-number>`
IDs and `vitals_per_encounter` counts, with canonical bpm/percent/mmHg/Celsius
units and observations inside clean encounters. `bed_events` uses `B<encounter-number>-<event-number>`
IDs and assigned/transferred/released journeys for non-outpatient encounters.
Transfers name the new bed and close the prior assignment in the same department;
open encounters have no release. Bed IDs are synthetic per encounter, not a fixed
inventory. `bed_transfer_rate` controls transfers. All six source entities exist;
Scale validation is reproducible with `make validate-generator`; Bronze
ingestion is available via `make batch-bronze-docker`. CSV API clean fixtures and CLI raw fixtures share the same schema.

### 3.4 `spark/` — Batch + Speed processing

| Path | Planned files | Responsibility | TV | Wk |
|---|---|---|---|---|
| `common/` | `config.py`, `schemas.py`, `iceberg.py`, `bronze.py`, `data_quality.py`, `normalization.py` | Implemented env config, canonical department/encounter values (`normalization.py`), shared SparkSession, Bronze DDL loader/validation, and batch validation/quarantine metrics. Processing schemas remain planned. **Reuse, don't duplicate.** | TV3 | 1, 3 |
| `batch/` | `ingest_bronze.py`, `bronze_to_silver.py`, `silver_to_gold.py`, `main.py` | raw Parquet → Bronze → Silver → Gold. TV1's `bronze_to_silver.py` rebuilds Silver from all Bronze rows with an entity registry (all six entities, including TV2 clinical FK/value validation) plus `silver.quarantine`; `make batch-silver-docker`. TV4's `silver_to_gold.py` builds four historical Gold tables with a deterministic cutoff and full-table overwrite. | TV3 (Bronze), TV1/TV2 (Silver), TV4 (Gold) | 2–3 |
| `streaming/` | `kafka_reader.py`, `kafka_to_bronze.py`, `bronze_sink.py`, `realtime_aggregates.py`, `main.py` | `kafka_to_bronze.py` wires the envelope reader to TV4's idempotent raw-byte Bronze/quarantine sink. `kafka_reader.py` retains bad events for quarantine and provides valid-only event-time dedup with a watermark for downstream consumers. | TV3, TV4 (sink/quarantine), TV1/TV2 (aggregates) | 4–5 |
| `ml/` | `length_of_stay.py`, `los_mlp.py`, `mlp_export.py` | **P3 optional (plan.md Optional E).** `los_mlp.py`: MultilayerPerceptronClassifier for "stay longer than 72 h" against a per type and department baseline, writes `gold.los_risk_model` with the network as JSON; `mlp_export.py` scores it in pure Python for the website assistant (`make gke-ml`, `docs/ml.md`). Spark ML Pipeline (Imputer → StringIndexer → OneHotEncoder → VectorAssembler → LinearRegression, tuned with TrainValidationSplit; RandomForest and per-encounter_type mean reported for comparison) trained on `silver.encounters` + `silver.patients`; writes `gold.length_of_stay_predictions` (full overwrite) and saves the PipelineModel. `make ml`, `make ml-query`; see `docs/ml.md`. Synthetic estimates, not clinical advice. | any | P3 |
| `analytics/` | `advanced_gold.py`, `bucketing_experiment.py`, `join_strategies.py`, `admission_trends.py` | Spark techniques beyond the core pipeline: `DataFrame.pivot`/`unpivot` (department × local hour → `gold.department_hourly_admissions`), a pandas grouped-aggregate UDF for exact LOS percentiles (`gold.department_los_percentiles`, checked against `percentile_approx`), and a storage-partitioned join experiment on Iceberg `bucket(N, encounter_id)` copies; read-only experiments on broadcast vs sort-merge joins and three-way join order, and an admission time series with window functions (rolling 7 days, `lag`, readmissions), runnable on Silver or on generator Parquet with `--parquet-dir`. `make spark-advanced`, `make spark-bucketing`, `make analytics-query`; Grafana dashboard *Advanced Analytics*; see `docs/spark-advanced.md`. | any | P3 |

### 3.5 `sql/` — Lakehouse DDL + Serving queries

| Path | Planned files | Responsibility | TV | Wk |
|---|---|---|---|---|
| `iceberg/` | `create_bronze_tables.sql`, `create_stream_bronze_tables.sql`, `create_silver_tables.sql`, `create_gold_tables.sql`, `create_ml_tables.sql`, `create_analytics_tables.sql` | TV2 six Bronze definitions; TV4 two stream Bronze/quarantine and four Gold definitions; TV1 Silver patients/encounters/quarantine plus TV2 lab_results/bed_events/medications/vitals | TV2/TV4 | 2–4 |
| `trino/` | `verify_bronze.sql`, `queries.sql`, `ml_queries.sql`, `analytics_queries.sql` | Bronze ID checks and 11 historical Silver/Gold queries run by `make query`; `ml_queries.sql` (P3) checks Gold length-of-stay predictions via `make ml-query`; `analytics_queries.sql` reads the pivot/UDAF Gold tables via `make analytics-query` | TV4 | 1–3 |
| `clickhouse/` | `schema.sql`, `views.sql` | Realtime serving tables: `realtime_hospital_state`, `realtime_department_metrics`, `realtime_lab_metrics` | TV3/TV4 | 5 |

### 3.6 `dashboard/grafana/` — Serving · TV4

| Path | Content | Wk |
|---|---|---|
| `provisioning/` | Trino/ClickHouse/Prometheus datasource YAML and file dashboard provider | 5, 7 |
| `dashboards/` | Generated JSON: Hospital Overview, Realtime Operations, Historical Analytics, Pipeline Monitoring | 5, 7 |

`dashboard/grafana/build_dashboards.py` generates the four JSON files;
`make dashboard-build` refreshes them. Live panels use the implemented ClickHouse
serving views documented in `dashboard/grafana/README.md`. `make dashboard-smoke`
(`scripts/grafana_smoke.py`) checks provisioning and runs the Trino-backed panels.

No manually-clicked dashboards; everything provisioned from these files.

### 3.6a `dashboard/quality_manager/` — Local quality demo tool

`server.py` serves a loopback-only Python standard-library API and the buildless
Vietnamese UI in `static/index.html`, `static/style.css`, `static/app.js`.
`make quality-web` reads actual batch demo reports, saves separate review notes,
and launches `scripts.data_quality_demo` with a fixed command. It does not
replace Grafana or mutate lakehouse tables. See its `README.md`; runtime state
is ignored under `results/data-quality/_manager`. Tests:
`tests/unit/test_quality_manager.py`, `tests/e2e/quality_manager.browser.cjs`.

### 3.7 `infra/` — Infra

| Path | Content | TV | Wk |
|---|---|---|---|
| `docker/` | Dockerfiles, service configs mounted by `docker-compose.yml` (Trino catalog, MinIO bootstrap, Kafka topic init, …) | TV2 (TV4 for Trino) | 1, 4 |
| `docker/kafka/` | `bootstrap-topics.sh`: create/validate hospital.events and hospital.dlq without deleting or repartitioning | TV2 | 4 |
| `docker/prometheus/` | Prometheus scrape configuration for actual Spark micro-batch progress and Kafka backlog; optional monitoring Compose profile | TV1/TV4 integration | 7 |
| `docker/spark/` | Spark 3.5.5 application image with pinned Python dependencies and pre-resolved Iceberg/Kafka connectors for Spark Operator jobs | TV3 integration | 6 |
| `docker/minio/` | Pinned source Dockerfile; `bootstrap.sh` creates the warehouse bucket safely with authenticated S3 | TV2 | 1 |
| `docker/iceberg-rest/` | REST fixture 1.9.0 image wrapper gives non-root catalog user ownership of persistent `/var/lib/iceberg` | TV2 | 1 |
| `docker/trino/`, `docker/trino/catalog/` | Implemented single-node Trino config, 1 GiB JVM heap, Iceberg REST/S3 catalog with environment-provided credentials | TV4 | 1 |
| `docker-compose.yml` stream profile | Spark 3.5.5 Structured Streaming reader with Iceberg/Kafka connectors and persistent `/tmp` volume; invoked by `make stream-bronze-docker` after `make kafka-up` | TV3 | 4 |
| `k8s/namespace.yaml` | Namespace `hospital-lake` | any | 6 |
| `k8s/minio/`, `k8s/iceberg/`, `k8s/trino/` | Storage + catalog + query engine manifests, PVCs | TV1 | 6 |
| `k8s/kafka/` | Strimzi `Kafka` + `KafkaTopic` resources, producer Deployment | TV2 | 6 |
| `k8s/spark/` | Spark Operator + `SparkApplication` (batch & streaming) | TV3 | 6 |
| `k8s/clickhouse/`, `k8s/grafana/`, `k8s/prometheus/` | Serving + observability manifests (= "observability" in `works.md`) | TV4 | 6–7 |
| `k8s/mongodb/`, `docker/mongodb/` | MongoDB event store: one document per accepted stream event, written by the stream (`spark/common/mongo.py`) and rebuilt from Iceberg by `spark/batch/mongo_backfill.py` | TV3/TV4 | 9 |
| `helm/` | Helm values for operators/charts (Strimzi, Spark Operator, Prometheus, …) | TV2/TV3/TV4 | 6 |

### 3.8 `tests/` — Shared

| Path | Content | Wk |
|---|---|---|
| `unit/` | Generators, schemas, normalization, validation, aggregation logic (unittest); `test_gold_metrics.py` uses local Spark | 1+ |
| `integration/` | Bronze fixture, persistence and verifier checks; five-minute stream progress probe logic; opt-in local Spark/Iceberg stream sink test; live Kafka → Spark and Spark → ClickHouse when services are available | 1+ |
| `e2e/` | Event → Kafka → Streaming → ClickHouse/Trino assertions; full regression suite | 5, 8 |

### 3.9 `scripts/` — Automation

| Planned file | Purpose | Wk |
|---|---|---|
| `bootstrap.sh` | One-time local setup | 1 |
| `bootstrap_bronze.py` | TV2 Week 2: Spark job creating/validating six raw tables without rewriting data | 2 |
| `bronze_smoke.py` | Host orchestration for isolated Parquet/Spark/S3/Trino contract checks, raw defects, reruns and explicit fixture cleanup | 2 |
| `kafka_smoke.py` | TV2 T2.2: host/internal listener probes with patient keys/order, DLQ transport and optional broker recreation persistence; `kafka-smoke`, `kafka-recovery` | 4 |
| `lakehouse_smoke.py` | TV2 Week 1: service checks, repeated bucket bootstrap, exact Spark/Trino row checks, optional storage/catalog recreation and isolated fixture cleanup | 1 |
| `trino_smoke.py` | TV4: row-count check; `--check-stack` probes engine/catalog/count/data, `--compose` uses container CLI. Uses `TRINO_HOST`/`TRINO_PORT` or `--server`; returns nonzero on failure. | 1 |
| `verify_bronze.py` | TV4: compare CSV/Parquet source count and stable-ID checksum with one Bronze `_batch_id` through Trino; `make verify-bronze` | 2 |
| `run_gold.py` | TV4: submit Gold Spark job using shared Iceberg/MinIO settings; `make gold` | 3 |
| `run_queries.py` | Run every titled statement in `sql/trino/queries.sql` through Trino, print results, exit 1 on an error or empty result; `make query` | 3 |
| `stream_gate.py` | Week 4 gate: producer at `GATE_RATE` → Kafka → Compose reader → Bronze; samples lag and requires every produced offset in Bronze exactly once; `make stream-gate`, summary in `results/stream-gate.json` | 4 |
| `checkpoint_demo.sh` | Checkpoint 1 demo: `make up` → `make batch` → `make query` → `make test` (`STREAM=1` adds Kafka + producer); see `docs/demo-script.md` | 4 |
| `stream_bronze_probe.py` | TV4: poll Trino for Bronze growth, quarantine and duplicate offsets over five minutes; `make stream-bronze-probe` | 4 |
| `reset.sh` | Dev reset (not a substitute for idempotency) | 1+ |
| `check_generator.py` | TV1 Week 2: actual six-entity schema/FK/count validation and same-seed scale reruns; `verify-generated`, `validate-generator`; JSON report in ignored `results/` | 2 |
| `data_quality_demo.py` | `make quality-demo`: isolated local Parquet → real Silver/Gold functions; verify expected corrections/rejections, schemas, row accounting and reruns; output before/after Markdown/JSON and Parquet in `results/data-quality/run-*`. Integration test: `tests/integration/test_data_quality_demo.py`. | 3, hardening |
| `seed.sh` | Generate + load demo dataset | 2 |
| `demo.sh` | Scripted final demo | 9 |
| `realtime_smoke.py` | Known-event Kafka → Spark → Iceberg/ClickHouse → Grafana assertions, optional local restart | 5 |
| `realtime_benchmark.py`, `analyze_benchmark.py` | Workload, bounded restart, coverage/latency/resource evidence and independent evidence validation | 7–8 |
| `realtime_maintenance.py`, `compact.py` | Published aggregate retention and measured Iceberg compaction | 8 |
| `iceberg_metadata_cleanup.py` | Unreferenced Iceberg metadata removal over the S3 API (`make iceberg-metadata-cleanup`) | 9 |
| `k8s_tools.py`, `k8s.py` | Pinned tools, isolated kind deployment, batch/stream/smoke entry points | 6 |
| `gke.py`, `gke_node_failure.py`, `gke_batch_benchmark.py` | GKE target (cluster, registry push, distributed manifests, website), machine-loss experiment, batch patients × executors grid | 9 |
| `guide_screenshots.cjs` | Annotated website screenshots (Vietnamese mode, mocked API) for `docs/guide/` | 9 |
| `benchmark.sh` | Planned batch + streaming benchmark orchestration | 8 |

Scale/failure-injection scripts (Week 7) also go here.

---

## 4. Shared contracts (search before changing — `AGENTS.md` §34)

| Contract | Canonical names | Defined in |
|---|---|---|
| Iceberg namespaces | `bronze`, `silver`, `gold` | `sql/iceberg/` |
| Bronze tables | `bronze.{patients,encounters,lab_results,medications,vitals,bed_events}_raw` | `plan.md` §7.1 |
| Streaming Bronze tables | `bronze.stream_events_raw`, `bronze.stream_events_quarantine` | `sql/iceberg/create_stream_bronze_tables.sql` |
| Silver tables | `silver.{patients,encounters,lab_results,medications,vitals,bed_events}` | `plan.md` §7.2 |
| Gold tables | `gold.hospital_hourly_metrics`, `gold.department_daily_metrics`, `gold.icu_occupancy`, `gold.lab_daily_metrics`, `gold.patient_timeline`, `gold.hospital_current_state` | `plan.md` §7.3 |
| Kafka topics | Implemented `hospital.events`, `hospital.dlq`; optional per-entity topics remain planned | `next_step.md` T2.2, `plan.md` §6 (single-event-topic alternative) |
| Event envelope | `event_id`, `event_type`, `event_time`, `source`, `version`, `payload` | `plan.md` §6 |
| ClickHouse tables | `realtime_hospital_state`, `realtime_department_metrics`, `realtime_lab_metrics` | `plan.md` §12.2 |
| Env vars | `MINIO_*`, `KAFKA_BOOTSTRAP_SERVERS`, `STREAM_KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPICS`, `KAFKA_STARTING_OFFSETS`, `STREAM_CHECKPOINT_LOCATION[_DOCKER]`, `CLICKHOUSE_*`, `TRINO_*`, `ICEBERG_CATALOG_URI`, `ICEBERG_WAREHOUSE`, `SPARK_MASTER`, `GOLD_AS_OF`, `GOLD_BEDS_PER_1000_PATIENTS`, `GOLD_BED_CAPACITIES`, `GOLD_TIMEZONE` | `plan.md` §26 → `.env.example`; Compose stream reader in `docker-compose.yml`; Spark loader in `spark/common/config.py`; Gold job in `spark/batch/silver_to_gold.py` |
| Bronze command | `make batch-bronze BATCH_ID=... [INPUT_DIR=data/generated] [ENTITIES="patients encounters ..."]`; alternate `batch-bronze-docker` uses Compose `bronze-ingest` and read-only `BRONZE_INPUT_DIR` mount. Immutable local Parquet, precreated matching Iceberg tables, one writer per table. Submission tests: `tests/unit/test_bronze_submit.py`. | `spark/batch/ingest_bronze.py`, `docker-compose.yml`, `Makefile`, `README.md` |
| K8s namespace | `hospital-lake` | `plan.md` §14 |

---

## 5. Data flow → directory map

```text
BATCH LAYER
generators/batch_generator ──► data/generated ──► spark/batch/ingest_bronze
    ──► bronze.* ──► spark/batch/bronze_to_silver ──► silver.*
    ──► spark/batch/silver_to_gold ──► gold.* ──► sql/trino ──► Grafana

SPEED LAYER
generators/stream_generator ──► Kafka hospital.* ──► spark/streaming/kafka_to_bronze
    ──► bronze.* (+ hospital.dlq) ──► spark/streaming/realtime_aggregates
    ──► ClickHouse (sql/clickhouse) ──► Grafana

SERVING         Trino (historical) + ClickHouse (realtime) ──► dashboard/grafana
INFRA           infra/docker (local first) ──► infra/k8s + infra/helm (Week 6+)
```

---

## 6. Where do I put …?

| I am writing … | Put it in |
|---|---|
| A new Spark helper used by >1 job | `spark/common/` |
| A new Kafka event type | `generators/stream_generator/event_models.py` + parser in `spark/streaming/` + `plan.md` §6 list |
| A new Gold table | `sql/iceberg/create_gold_tables.sql` + `spark/batch/silver_to_gold.py` + consumer (query/dashboard) |
| A dashboard panel | `dashboard/grafana/build_dashboards.py`, then `make dashboard-build` |
| A config value | `.env.example` + `spark/common/config.py` (never hardcode) |
| A one-off debug script | Don't commit it — or make it reusable in `scripts/` |
| A new top-level command | `Makefile` target |

Clinical Silver tests: `tests/unit/test_silver_clinical.py` cover FK propagation,
raw quarantine, interval boundaries/nonfinite values, domain normalization,
duplicates, lineage, reruns and all four DDL output schemas.

Kafka local commands: `kafka-up`, `kafka-topics`, `kafka-stop`, `kafka-smoke`,
`kafka-recovery`. Compose adds optional `kafka`/`kafka-init` and `kafka-data` volume.
Host port/partition defaults are in `.env.example`; `tests/unit/test_kafka_smoke.py`
checks probe failure/order behavior, partition input validation and profile isolation.

## Live deployment additions (2026-11-19)

| Path | Purpose / consumer | Milestone |
|---|---|---|
| `dashboard/hospital/` | Python read API, Cloudflare Worker, static website and Worker tests; real Trino/ClickHouse consumers | VPS demo |
| `infra/deploy/` | API image and persistent Compose live overlay, private tunnel | VPS demo |
| `docs/stays.md` | The website on published stays: flow, commands, measurements | P0/P1 |
| `spark/claims/` | Published stays: shared rules, Bronze/Silver/Gold batch, stream, daily fold of finished stream days into batch, long-stay network | P0/P1 |
| `generators/stay_replay/` | Sends real admissions and discharges to Kafka at a fixed rate, adds broken copies and keeps their ledger | P1 |
| `dashboard/claims/` | Read API and the seven pages of the website (`data.html`: stores and read-only queries); `flow.html` plays the way of the data step by step; every page is in English and Vietnamese (`static/lang.js`) | P1 |
| `infra/k8s/claims/` | Jobs `land`, `batch`, `model`, `stream`, `fold` and the topic `hospital.stays` (`make gke-claims STEP=...`) | P0/P1 |
| `generators/stream_generator/provincial.py` | Poisson arrivals, clinic queues and ward beds calibrated to published figures of a large Hanoi general hospital | P1 |
| `generators/hospital_model.py` | One hospital model for the history and the live simulator, built on real admissions | P0/P1 |
| `generators/real_admissions/` | Downloads and prepares the Brazilian admissions (SIH/SUS) inside the cluster; no source data in Git | P0 |
| `generators/batch_generator/history.py` | Six source entities for a range of days of that model; used by `run_pipeline.py --real-admissions` | P0 |
| `spark/batch/check_history.py` | Compares a generated history with the real admissions it copies, before it replaces the tables in use | P0 |
| `spark/common/icd10.py` | ICD-10 chapters shared by the generators, the long-stay model and the website | P0/P1 |
| `infra/k8s/gke/iceberg-next.yaml` | Second Iceberg catalog, to build data beside the tables in use | P2 |
| `docs/hospital-profile.md` | Hospital statistics and simulation assumptions | VPS demo |
| `generators/stream_generator/daily_service.py` | Persistent daily synthetic journeys and Kafka outbox; returning legacy patients | P1 |
| `generators/stream_generator/handover.py` | T0 handover of one group of legacy (batch) open visits and patients to the live simulator (`make gke-handover`) | P1 |
| `spark/batch/live_daily_gold.py` | Hourly historical department totals from the Silver event ledger | P0/P1 |
| `spark/batch/stream_silver_input.py` | Raw stream events (`bronze.stream_events_raw`) shaped like the batch Bronze tables for the stream part of Silver | P1 |
| `spark/batch/nightly_recompute.py`, `infra/k8s/spark/nightly-recompute.yaml` | Daily batch recompute (01:17 UTC): stream part of Silver, batch Gold, long-stay model (`make gke-schedule-nightly`) | P1 |
| `spark/common/schema_evolution.py` | Add missing Iceberg columns (Silver `_source`, model stream metrics) | P1 |
| `scripts/live_batch_loop.py`, `scripts/live_gate.py` | Run/retry batch recomputation and execute the live integration gate | VPS demo |
| `infra/k8s/observability/` | Peer observability manifests, independent of live Compose deployment | P2 |
| `infra/k8s/gke/` | GKE-only manifests: 4-node MinIO, website (API, nginx gateway, Ingress, certificate), hourly Gold CronJob | P2 |
| `infra/deploy/nginx/`, `infra/deploy/web.Dockerfile` | Website gateway for Kubernetes, same rules as `dashboard/hospital/worker.mjs` | P2 |
| `artifacts/gke/` | Committed, secret-free evidence of GKE runs (smoke, batch, node failure) | P2 |
| `docs/live-deployment.md` | Operations, credentials, rebuild and validation boundaries | VPS demo |

These tasks are now implemented together at the user's request; no teammate handoff is required.

The website (`dashboard/hospital/static/`) has five pages, three of them split into tabs (`role=tab`, the URL hash keeps the tab): Overview (`index.html` + `overview.js`: speed-layer figures, hourly arrivals, lab share, bed use from `/api/rooms`, 14 days from `/api/history`, Gold via `/api/gold`, operations now); Happening now (`live.html` + `live.js`: speed buttons ×1/×200/×500 and pause on `/api/simulation`, events per minute from `/api/event-rate`, the newest events from `/api/live-feed` and, inline, the path of one event from `/api/event-trace`, all in `live_feed.py`; tabs Beds (`wards.js`) and Stream health (`demo.js`, Prometheus)); Data flow (`flow.html`: `flow.js` plays the speed, batch and quarantine scripts step by step from `flow-steps.js` (diagram geometry and both languages, checked by `dashboard/hospital/flow.test.mjs`), `flow-freshness.js` shows the freshness tiles from `/api/freshness`); Patients (`patients.html`: tabs Find (`patient-search.js`), Manual entry (`demo.js`), Long-stay estimate (`assistant.js`)); Engineering (`tech.html`: tabs Needs attention (`issues.js`, `/api/data-issues` from `data_issues.py`, count badge in the navigation), Batch import and SQL (`demo.js`, `/api/demo/*` in `demo_api.py`)). `shared.js` holds the navigation, icons, tabs and journey timeline; `charts.js` the SVG charts; `ui.css` the shared look on top of `style.css`. The old addresses (`dashboard.html`, `wards.html`, `streaming.html`, `manual.html`, `assistant.html`, `batch.html`, `sql.html`, `issues.html`) are redirects to the matching tab, and `tech.html#pipeline` to `flow.html`. `/api/weekly` has no page; it stays for `scripts/department_week_report.py` and `tests/e2e/hospital_live.browser.cjs`. `scripts/guide_screenshots.cjs` and `docs/guide/huong-dan-teammate.md` still show the old pages.

The standalone TV4 deployment is in `infra/k8s/observability/`. Its entry point is `make k8s-observability-up` and its manifest tests are in `tests/unit/test_k8s_observability.py`. See [standalone deployment](infra/k8s/observability/README.md).
