# Realtime pipeline

> This page describes the stream of the synthetic hospital. The stream behind the website is in `docs/stays.md`.

The local implementation now connects Kafka → Spark Structured Streaming →
Iceberg/ClickHouse → Grafana. All data is synthetic. Historical analytics remain
in Iceberg/Trino; ClickHouse receives only aggregate snapshots.

## Run

```bash
make setup
make up
make realtime-up
make stream
make monitoring                  # optional Prometheus + Pipeline Monitoring dashboard
make realtime-recovery PYTHON=.venv/bin/python
make produce PYTHON=.venv/bin/python KAFKA_BOOTSTRAP_SERVERS=localhost:9092 RATE=100 DURATION=60
```

When a producer run ends (its duration or event limit, Ctrl+C, or SIGTERM when
Kubernetes stops the `stream-generator` pod), it sends a DISCHARGE (and
BED_RELEASED) for every visit it left open, so its patients do not stay in the
live census; `--keep-open` skips this. Runs from before this change left visits
open. On GKE they are discharged through Kafka with
`HOSPITAL_K8S_TARGET=gke python -m scripts.k8s --env-file results/gke/gke.env close-run --run-id <run>`.
The run ID is the 12 digits after `ES` in the encounter ID. The event ID comes
from the encounter ID, so a second run does not discharge a visit twice. It
sends no BED_RELEASED: the census and the live room map
(`sql/trino/live_room_occupancy.sql`) close a visit on its DISCHARGE. On
2026-12-10 this discharged the 423 visits of run `261205123013`, 45 of them in
the ICU.

Copy new ClickHouse settings from `.env.example` if upgrading an older `.env`.
The example passwords are only for the local synthetic demo. `realtime-up`
creates the writer and the Grafana read-only account. The latter may change only
the query timeout setting required by the plugin, as described in the
[Grafana configuration guide](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/).

Run the known-event smoke/recovery test on a quiet stack, without another producer.
It checks current patients N→N+1→N, duplicates, late events after watermark
advancement, recomputed lab flags, all eight realtime panels, optional process
restart, and exact Kafka coordinates/content hashes through Trino. A failed test
can leave its clearly prefixed synthetic encounter active; its logs identify the
run. Use an isolated Compose project for repeatable testing.

For an isolated project, pass the same project/env file to every command:

```bash
make realtime-recovery PYTHON=.venv/bin/python \
  COMPOSE='docker compose -p hospital-demo --env-file results/demo.env' \
  REALTIME_ENV=results/demo.env
```

Set distinct host ports in that env file if another stack is running. Keep
`CLICKHOUSE_URL` and `KAFKA_BOOTSTRAP_SERVERS` consistent with those host ports.
`make realtime-stop` stops the realtime worker and preserves state. Stop the
optional services with `docker compose --profile kafka --profile realtime
--profile monitoring stop`; do not delete volumes to simulate recovery.

## Processing contract

- The raw query retains every Kafka record, including duplicate event IDs.
  Valid records go to `bronze.stream_events_raw`; malformed/invalid payloads go
  to `bronze.stream_events_quarantine` with their original bytes and reasons.
  Both are idempotent by topic/partition/offset. The two writes are retry-safe,
  but are not a multi-table transaction. There is no Kafka DLQ publisher in this
  path; the persistent Iceberg quarantine is the implemented error sink.
- The serving query validates payloads, normalizes departments, rejects timestamps
  more than five minutes in the future or more than `STREAM_MAX_EVENT_AGE_DAYS`
  (default 365) before the event reached Kafka (`EVENT_TIME_TOO_OLD`; without this
  limit one event dated 1900 would pass the nightly recompute and stretch the hourly
  Gold tables back to 1900). A number too large for a float is an invalid value, not
  an error: an exception in the validation would stop both queries. The serving query uses Spark's ten-minute event-time
  watermark with event-ID deduplication. Watermarks propagate over completed
  micro-batches; late records are not guaranteed to be rejected immediately at
  startup. See [Spark's watermark/deduplication semantics](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#streaming-deduplication).
- `silver.realtime_events` is a narrow accepted-event ledger partitioned by day.
  `silver.realtime_encounters` holds the latest lifecycle state and discharged
  tombstones. Encounter identity belongs to the first observed patient. Identity
  conflicts and admission/transfer events after discharge are retained in
  `silver.realtime_rejected`, linked to Bronze by event ID. A new admission after
  discharge needs a new encounter ID.
- An older admission can establish that a transfer belongs to an admitted
  encounter; it cannot reopen a discharged encounter. Current-patient and ICU
  counts use distinct patient IDs among admitted, non-discharged encounters.
  They reflect accepted realtime events. Legacy (batch) visits enter them only
  through the handover below, as live events. Events discarded beyond the watermark
  require a separate replay/reconciliation; this is not a clinical census.
  Checked on GKE on 2026-12-11: five admissions dated 2025-06-01 sent to Kafka
  were stored in `bronze.stream_events_raw` (5 rows), and `silver.realtime_events`,
  `silver.realtime_encounters` and `silver.realtime_rejected` had 0 rows for them.
  The watermark had already advanced with the live producer, so this holds for a
  running job, not for the first micro-batch of a job with no checkpoint. To
  repeat it (an `event_time` older than `STREAM_MAX_EVENT_AGE_DAYS` now goes to the
  quarantine instead, so use one a few days old), send `ADMISSION` envelopes (`generators.stream_generator.event_models.envelope`)
  with an old `event_time` and IDs `ET0TEST-n` through `kafka_sender` in the
  `hospital-api` pod, wait a few micro-batches, then count `encounter_id LIKE 'ET0TEST%'`
  in the three Silver tables and the same IDs in `bronze.stream_events_raw`.
- Spark calculates department admission/discharge and abnormal-lab counts in
  one-second event-time buckets. ClickHouse views apply rolling 5/15-minute
  bounds at query time, so windows expire even when no new events arrive.
- A writer inserts department/lab/hospital snapshots, then publishes their common
  version. Unpublished partial writes stay invisible. ReplacingMergeTree with
  `FINAL` makes HTTP insert retries safe for these keys. This is a single-writer
  design, not a general exactly-once or cross-query transaction guarantee.
- Both streaming queries have separate persistent checkpoints beneath
  `REALTIME_CHECKPOINT_LOCATION`. Do not run another serving writer on the same
  Silver tables/checkpoints. Bronze and serving can temporarily be at different
  Kafka offsets; monitor both.

## Metrics and retention

`http://localhost:8090/metrics` exposes completed micro-batch rates, duration,
late/duplicate counts and state memory. Kafka backlog is broker log-end minus
each query's last completed end offset. Structured Streaming manages progress in
its checkpoint, so a Kafka consumer-group lag exporter alone would be misleading.
`/progress` exposes Spark's last progress JSON. Prometheus is at port 9090.

ClickHouse's `latency_p50_seconds` / `latency_p95_seconds` estimate per-batch time
from Kafka arrival to the hospital snapshot write (approximate timestamp
percentiles). They are not global percentiles, and exclude subsequent Grafana
refresh time. `invalid_events` counts records already visible in Bronze
quarantine when that snapshot is calculated; the raw query can lag behind.

```bash
COMPOSE='docker compose' .venv/bin/python -m scripts.realtime_benchmark \
  --rate 100 --duration 1800 --restart-at 900
.venv/bin/python -m scripts.analyze_benchmark results/realtime-benchmark
.venv/bin/python -m scripts.realtime_maintenance --hours 24
```

The benchmark writes JSONL samples, Docker resource use, a Bronze coverage
report and a final summary under `results/realtime-benchmark/`. A successful
run must also drain the serving query to the workload's final Kafka offsets.
The runner queries Trino through HTTP at `TRINO_URL`, or
`http://localhost:${TRINO_PORT:-8080}`. The standalone Bronze gate accepts
`--trino-url URL` / `TRINO_URL` too; its older CLI mode remains available.
Compose uses Trino's shipped curl health check, avoiding another Java process
inside the server's memory limit for every probe. The gate obtains Kafka end
offsets using a short-lived Python consumer without a consumer group or commits;
it uses the same host endpoint as the producer. The broker's protocol health
check retains its CLI but bounds that extra JVM's heap to 16–64 MiB.

The analyzer writes `validated-summary.json` with evidence hashes. It checks
observation gaps, actual latency/resource measurements, duration, restart and
both queries' final offsets. It never upgrades a failed runner result to PASS.
Its maximum per-batch p95 is not a global event latency percentile. Kafka offset
differences, rather than Spark's repeated input scans inside `foreachBatch`,
measure the number of records processed per observed batch.

The maintenance command needs the admin password in the env file. It removes
old aggregate snapshots, always keeping the latest publication and its data,
including when the stream has been idle longer than the retention period.
Run it periodically; there is no automatic maintenance scheduler. Iceberg
history/tombstones are retained for replay and require explicit maintenance.

To measure file compaction, first stop the producer, wait until both queries
reach Kafka's end offsets, and stop the stream writer. Then run:

```bash
make realtime-stop
make compact PYTHON=.venv/bin/python COMPACT_TABLE=iceberg.bronze.stream_events_raw
make stream
```

`results/compaction.json` records before/after file counts, total bytes, full-row
hash sum, row count, rewrite duration and scan duration. Count/hash changes fail
the job. A single scan timing includes cache/JIT effects; it is not proof of a
general query speedup. Compaction preserves prior snapshots and does not expire
them or automatically reclaim their old files.

## Validation

```bash
make test PYTHON=.venv/bin/python
RUN_REALTIME_TESTS=1 .venv/bin/python -m pytest tests/integration/test_realtime_state.py -q
make test-stream-bronze PYTHON=.venv/bin/python
```

Use Java 17 for host PySpark. The local state test uses an isolated temporary
Iceberg warehouse and verifies order, identity conflicts, terminal discharge
and replay, including on UTC+7 hosts. `tests/integration/realtime_contract_smoke.py`
additionally checks actual Spark→Iceberg→ClickHouse publication/idle-window
behavior; it requires a new empty isolated stack and `LIVE_SMOKE_ISOLATED=1`.
See `progress.md` for the latest measured results and remaining milestones.

## Handover from the legacy system (T0)

The batch dataset stands for the legacy system's export; the live simulator is
the new system. `python -m scripts.k8s handover` (or `make gke-handover`) moves
one group of legacy patients into the live hospital:

- **Group:** batch patients whose number modulo 2000 is 7
  (`HANDOVER_SHARD` in `scripts/k8s.py`), 2,350 patients. A 1 in 1000 group had
  35 open ICU visits; on 2026-12-11 the live ICU had 21 free beds, so the group
  was halved.
- **Open visits:** each bed visit of the group with no discharge time in
  `silver.encounters` gets a free bed in the simulator's resource calendar, an
  ADMISSION at the handover time with the same `encounter_id` and `patient_id`
  (the legacy admission time is kept in the payload), and a BED_RELEASED and
  DISCHARGE after a remaining stay drawn from the hospital profile (1 to 9
  days). The events go through the simulator's outbox and Kafka like any other
  event (`generators/stream_generator/handover.py`).
- **Returning patients:** the other patients of the group form a pool. 20 % of
  new live visits (a team assumption, `RETURNING_SHARE` in `daily_service.py`)
  take a pool patient's ID instead of a new one and send no new registration.
  Each pool patient comes back at most once.
- **Patient record:** a legacy code reads both the batch history and the live
  visits; a legacy visit that continues live shows as handed over. Live visits
  come from the MongoDB event store (index on `patient_id`), Trino is the
  fallback.

Event IDs (`HO-<encounter>-nn`) and the `handover_visits` table make a second
run add nothing. A visit whose ward has no free bed is counted as `no_bed` and
not handed over.

Measured on GKE on 2026-12-11 at 07:29 UTC: 50 open visits and 2,350 patients
selected; 44 visits handed over (ICU 19, CARDIOLOGY 10, INTERNAL_MEDICINE 8,
SURGERY 7), 6 without a free bed, 2,300 patients in the pool. Within 3 minutes
`silver.realtime_encounters` had the 44 visits open and the live ICU count went
from 139 to 158 of 160 beds. The record of `P00018007` lists its legacy visits,
the open ICU visit as handed over in the batch history and as inpatient in the
live part. Record lookups: 11 to 14 s for legacy codes (Trino), 0.1 s for live
codes (MongoDB, 4.5 s with Trino before).

**Second handover, 2026-12-12 (real admissions).** With the history of `docs/data-model.md` every open
visit moves, and each leaves when the real admission did. The records come from the landing files of the
batch, not from Silver:

```bash
kubectl -n hospital-lake exec deploy/hospital-api -- \
  python -m generators.stream_generator.handover --history s3a://warehouse/next/_landing/history-v1
```

4,061 open visits were handed over (none without a bed) and 4,468 patients can come back. The stream
showed all 4,061 patients about 6 minutes after the simulator was enabled. The history ends on 2026-12-12
and the live arrivals start on 2026-12-13, so the two sides meet.

Limits of the first handover: the batch export ends on 2026-09-01 while the handover ran on
2026-12-11 into a live hospital that started on 2026-11-21, so the dates of
the two sides do not meet; the handover covers one group of the legacy
patients, not all 4.7 million; patients handed over before their legacy visit
ended keep that visit open in `silver.encounters`, because the batch layer does
not read live events back.
