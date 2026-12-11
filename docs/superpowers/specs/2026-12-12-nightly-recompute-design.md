# Nightly batch recompute of the stream part — design

Status:
- Decisions by the teammate (TV4, 2026-12-12): approach **1b** (each night rebuild only the stream
  part of Silver) and **2a** (a handed-over legacy visit is closed by its stream discharge).
- Everything marked *implementer's call* was decided while writing this document and can be
  corrected.

## Why

Today the batch layer only changes when someone runs `make k8s-batch` / `scripts.k8s batch`. Its
Silver reads only the batch Bronze tables (`bronze.*_raw`, loaded from Parquet). Realtime visits
never reach `silver.encounters`, batch Gold or the long-stay MLP. The only recomputation of new data
is the hourly `live-daily-gold` CronJob, and it covers one table.

In a Lambda architecture the batch layer must periodically recompute, from the raw master data,
what came through the speed layer. Its result then replaces the speed layer's numbers for finished
days. The lecturer will ask about this; today the honest answer is "only the per-department counts".

## Goal

Once a day, a scheduled Spark job:
1. Rebuilds the **stream part** of every Silver table from the raw stream events
   (`bronze.stream_events_raw`) up to a cutoff of 00:00 UTC of the run day. It uses the batch
   cleaning rules, so bad rows go to `silver.quarantine` with reasons.
2. Recomputes batch Gold from the whole of Silver (batch part plus stream part) with
   `GOLD_AS_OF = cutoff`.
3. Retrains the long-stay MLP on Silver, with every stream visit included.

After a run:
- the stream visits of every finished day are in `silver.encounters` and the other Silver tables;
- batch Gold covers every day before the cutoff, so `department_daily_unified` shows `batch` for
  those days and `live` only for today;
- `/api/assistant/model` shows a new `trained_at`;
- handed-over legacy visits that the stream discharged are closed in Silver with their real
  admission time.

## Non-goals

- No change to the speed layer: Kafka, streaming job, ClickHouse, MongoDB, `live-daily-gold`.
- The batch part of Silver (202.7 million Bronze rows, 4.7 million patients) is **not** rebuilt
  nightly. It changes only when someone runs the full batch, as today.
- No stream rows are copied into `bronze.*_raw`. Bronze stays append-only.
- No replay of `bronze.stream_events_quarantine`.
- `advanced_gold` and `length_of_stay.py` are not part of the nightly run.

## Anti-goals

- The nightly run must never delete or change batch-part Silver rows, with one exception: the
  handed-over visits of section 4.
- A rerun with the same cutoff and the same Bronze snapshot gives the same business columns in
  Silver, Gold and quarantine. `_processed_at` and the model row id may differ.
- A failed night leaves the previous Silver and Gold readable. Each table is replaced by its own
  commit, as today.
- The run must not starve the stream job so that live latency breaks.

## Approaches considered

- **1b + 2a — chosen. Rebuild only the stream part nightly; Gold and the model from all of Silver.**
  - Silver rows get a source label.
  - The nightly job overwrites only `stream` rows. The full batch overwrites only `batch` rows.
- **A — rejected. Rebuild all of Silver nightly from batch Bronze plus the stream.**
  - Each night would re-clean 202.7 million Bronze rows on the shared `e2-standard-2` nodes.
  - Silver dominated the measured batch grid (`docs/gke.md`, about 10 min at only 30 k patients).
  - It would take hours and add nodes every night.
- **Copy closed stream visits into `bronze.*_raw` — rejected.**
  - Open visits either go missing from batch Gold, or get a second, conflicting row once discharged.
  - Silver quarantines conflicting rows that share a key.
- **2b — rejected. Ignore handed-over visits.**
  - The legacy visits open on 31/08/2026 would stay open forever.
  - Their discharges and lengths of stay would be wrong.

## What the deployed stream actually sends

The GKE stream does **not** come from `generators/stream_generator/event_models.py`: its producer
Deployment runs 0 replicas (`infra/k8s/kafka/producer.yaml:7`). Events come from three sources:

| Source | Code | IDs | Notes |
|---|---|---|---|
| Provincial simulator, profile `bach-mai-v1` | `provincial.py` via `daily_service.py` | `P-<visit>`, `E-<visit>`; returning patients may reuse batch `P…` IDs | Event types below |
| Manual entry on the website | `manual_visits.py` | `P-MAN-…`, `E-MAN-…`, event ids `MAN-…` | Undo sends `DISCHARGE`/`BED_RELEASED` with `correction='admission_entered_in_error'`, or a compensating `TRANSFER` with `correction='transfer_entered_in_error'` |
| Handover of legacy visits | `handover.py` | the **batch** `E…`/`P…` IDs, event ids `HO-…` | `ADMISSION` at handover time T0 with `handover_from='legacy'` and `legacy_admission_time`; later `DISCHARGE` |

Provincial visit events, per visit (`provincial.py:230-285`):
- `PATIENT_REGISTERED`: identity (`full_name`, `national_id`). With the `bach-mai-v1` profile it
  also carries `age_years`, `condition_group` and an outpatient diagnosis. There is **no `gender`,
  `birth_year` or `city`**.
- `VITAL_MEASUREMENT` (triage).
- `CONSULTATION_STARTED`: `specialty` (a Vietnamese specialty name), room, doctor.
- Optional `LAB_RESULT`: glucose in **mmol/L**, reference range 3.9–6.1.
- Then **either** `OUTPATIENT_COMPLETED`, **or** `ADMISSION` (`department` = canonical ward,
  `encounter_type` inpatient/icu) + `BED_ASSIGNED`, optional `SURGERY_STARTED`/`SURGERY_COMPLETED`,
  then `BED_RELEASED` + `DISCHARGE`.
- Every payload repeats `patient_id`, `encounter_id`, `specialty`.

## Design

### 1. Stream adapter — `spark/batch/stream_silver_input.py` (*implementer's call* on the name)

Input:
- `iceberg.bronze.stream_events_raw`: parse `raw_payload` (the envelope) and keep
  `event_time < cutoff`;
- deduplicate on `event_id`.

Output: one DataFrame per Silver entity, in the column layout of the matching batch Bronze table
(`sql/iceberg/create_bronze_tables.sql`). These frames feed the existing
`prepare → rules → output` steps of `bronze_to_silver`.

| Entity | From | Mapping |
|---|---|---|
| patients | `PATIENT_REGISTERED`; the first event of a patient id with no registration | `gender` NULL; `birth_year = year(event_time) - age_years` when `age_years` is present, else NULL; `city` NULL; identity fields; `created_at` = first event time. A patient id that already exists in batch Silver (returning patient) is **not** emitted: the batch row stays authoritative. |
| encounters | the visit's events | `encounter_type`: from `ADMISSION` if present, else `outpatient`. `admission_time`: the `ADMISSION` time for inpatient/icu, the `CONSULTATION_STARTED` time for outpatient. `discharge_time`: the `DISCHARGE` (or `OUTPATIENT_COMPLETED`) time if before the cutoff, else NULL. `status`: `discharged` / `admitted`. `department`: `ADMISSION.department`; for outpatient visits, the specialty mapped through a new explicit table `SPECIALTY_DEPARTMENTS` in `spark/common/normalization.py`, which must cover every specialty the generators emit (tested). |
| lab_results | `LAB_RESULT` | `lab_result_id = event_id`. `mmol/L` glucose converted to `mg/dL` (× 18.016, value and reference range); other units passed through, so Silver's unit rule still applies. |
| vitals | `VITAL_MEASUREMENT` | `measurement_id = event_id`; vital fields |
| medications | `MEDICATION_ORDER` (manual entry only) | `medication_id = event_id`; `start_time = event_time` |
| bed_events | `BED_ASSIGNED`, `TRANSFER`, `BED_RELEASED` | `event_type` translated to Silver's `assigned` / `transferred` / `released` (`bronze_to_silver.py:236`); `bed_id`, or `to_bed_id` on TRANSFER |

Not mapped: `SURGERY_*`, `CONSULTATION_STARTED` itself, `OUTPATIENT_COMPLETED` itself (beyond
encounter times), triage/room metadata. They stay in raw Bronze, MongoDB and the speed layer.

Manual corrections:
- An encounter whose `DISCHARGE` carries `correction='admission_entered_in_error'` is **dropped**,
  together with its clinical rows (it never happened).
- A `TRANSFER` with `correction='transfer_entered_in_error'` and the transfer it undoes are both
  dropped.
- Neither case goes to quarantine; the dropped count is logged.

Lineage columns:
- `_source = 'stream'`;
- `_batch_id = 'stream-<cutoff date>'`;
- `_event_id`: the stream event id (for encounters, the id of the event that set
  `admission_time`);
- `_schema_version` from the envelope;
- `_ingested_at` from the raw row.

Conflicts the raw events contain (two admissions for one encounter, an encounter naming two
patients, a discharge before its admission) are emitted as they are, so Silver's existing rules
quarantine them. The one deliberate exception is handover (section 4).

### 2. Silver: source label and partial overwrite

- Add a `_source STRING` column to every Silver entity table, and to `silver.quarantine`, via an
  Iceberg `ALTER TABLE … ADD COLUMN` migration under `sql/iceberg/migrations/`.
- Existing rows are NULL, which means `batch`. The full batch writes `'batch'` from now on.
- **Nightly (stream part):** `bronze_to_silver` gets a mode such as `--part stream --cutoff <ts>`.
  - Entity inputs are the adapter frames.
  - `prepare` lookups (known patients, known encounters) use batch-part Silver plus the stream
    frames built earlier in the same run.
  - Each table is written with `writeTo(...).overwrite(_source = 'stream')`.
  - Quarantine is written with `overwrite(_source = 'stream' AND entity = <entity>)`.
- **Full batch (unchanged inputs):** the writes change from `overwrite(True)` to
  `overwrite(_source IS NULL OR _source = 'batch')`, so a full batch never deletes the stream part.
  The rows of handed-over encounters are the exception in section 4.
- Data quality rule change, *implementer's call*: `gender` and `birth_year` may be NULL **only for
  `_source = 'stream'`**. The stream has no gender, and some profiles have no age. Invalid non-NULL
  values are still rejected. The MLP already maps a NULL gender to `UNKNOWN` (`los_mlp.py:67`).
  Without this rule change every stream patient, and therefore every stream visit, would be
  quarantined.

### 3. Gold and MLP

- `silver_to_gold` reads all of Silver, as today, with `GOLD_AS_OF = cutoff`. GKE currently pins
  `GOLD_AS_OF=2026-09-01`, which is why batch Gold stops at 31/08/2026.
  - Gold reads only 0.3 GB of Silver. A full Gold recompute was not measured at this size; the
    first nightly run measures it.
- `department_daily_unified` needs no change: batch wins up to its last day.
- `los_mlp.py --as-of <cutoff>`: the hash sample keeps about 200 k of about 14 M visits. Add
  "always include rows with `_source = 'stream'`", so the model really trains on the new data.
  The website already reads the latest model row.
- Each model row also records the metrics (AUC, Brier, count) **on the stream visits of the test
  split alone**, so the page and the docs can show how the model does on the new data. Stream
  visits have no gender (always `UNKNOWN`), only glucose among the labs and near-constant triage
  vitals, so this number is expected to be close to the per-type baseline. Improving what the model
  can learn (data with real signal) is a separate, later project.
- Gap months (September–November 2026, when no generator ran) stay empty. That is correct.

### 4. Handed-over legacy visits (2a)

- A handover `ADMISSION` (`handover_from = 'legacy'`) refers to a batch encounter that was open on
  31/08/2026.
- The adapter emits that encounter as a stream-part row:
  - `admission_time = legacy_admission_time`;
  - type and department from the batch row;
  - `discharge_time` from the stream `DISCHARGE`, or NULL if still open;
  - `_source = 'stream'`.
- Rule: **for these encounter ids the stream row replaces the batch row.**
  - The nightly write deletes the batch-part rows of exactly the handed-over encounter ids, in the
    same commit as the stream overwrite.
  - The full batch skips those ids when it writes the batch part.
- The handover's clinical events (labs and vitals during the remaining stay) attach to the same
  encounter id. Batch-part clinical rows of that encounter stay as they are.
- The handed-over set is logged with its count.

### 5. Scheduling on GKE

- A `ScheduledSparkApplication` named `nightly-recompute`, using Spark operator 2.4.0 (already
  installed). No new RBAC is needed.
  - Image and volumes as `infra/k8s/spark/hospital-batch.yaml`.
  - Driver script `spark/batch/nightly_recompute.py`: stream Silver → Gold → MLP in one Spark
    session. `silver_to_gold.main` and `los_mlp.main` stop their session today; they get a
    callable that takes a session.
- `concurrencyPolicy: Forbid`. Retries: `OnFailure`, 1 retry.
- Schedule `17 1 * * *` UTC, i.e. 08:17 Vietnam (*implementer's call*; it is one manifest line).
  The cutoff is computed in the driver as 00:00 UTC of the run date; `--cutoff` overrides it for
  reruns and tests.
- Executors start at 2 × 1 core on the default node pool, like `hospital-batch`. The first run is
  triggered by hand and measured: duration per step, rows, nodes before and after. The result is
  recorded in `docs/gke.md`. No document quotes a runtime before it is measured.
- Logging per AGENTS.md §25:
  - the cutoff and the Bronze snapshot ids read;
  - stream rows read and duplicates dropped;
  - rows per adapter entity;
  - corrections dropped and handed-over encounters;
  - Silver valid/quarantined per entity;
  - Gold rows;
  - model run id and AUC;
  - duration per step.

### 6. Website and docs

- `data_issues.py`: `silver.quarantine` rows with `_source = 'stream'` are labelled `stream`, not
  `batch`.
- Freshness table: the "Gold (batch)" row shows the nightly schedule (next run time) instead of
  "on demand".
- Data flow page (`flow-steps.js`): the batch script and speed step 7 gain the nightly rebuild. One
  sentence each, in English and Vietnamese, with no runtime numbers until measured.
- `sitemap.md`, `docs/ml.md` ("Not scheduled" becomes the schedule) and `docs/demo-guide-vi.md`.

## Tests (minimum)

- **Unit, adapter (local Spark), with events shaped like the provincial, manual and handover
  generators:**
  - outpatient and inpatient visits;
  - a visit open at the cutoff;
  - a discharge after the cutoff;
  - duplicates;
  - glucose unit conversion;
  - an unmapped specialty goes to quarantine;
  - an undone manual admission is dropped;
  - a handed-over visit gets `legacy_admission_time`;
  - a returning batch patient is not re-emitted.
- **Unit:** `SPECIALTY_DEPARTMENTS` covers every specialty in `provincial.py` / `hanoi_mix.py`.
- **Unit, Silver writes:**
  - the stream mode overwrites only `_source = 'stream'` rows;
  - the full batch keeps stream rows;
  - handed-over ids end with exactly one row.
- **Existing tests stay green:** `bronze_to_silver`, `silver_to_gold`, `los_mlp`, `data_issues`.
- **Integration (local compose):** produce provincial events, run `nightly_recompute.py` with an
  explicit cutoff, then query through Trino:
  - the stream visit is in `silver.encounters` with `_source = 'stream'`;
  - batch Gold has that day;
  - `department_daily_unified` shows `batch` for it;
  - a new `los_risk_model` row exists.
  - A second run with the same cutoff changes no business column.
- **GKE:** one hand-triggered run, then the same checks, with the timing recorded.

## Left to the implementer

- Module, option and manifest names.
- The exact `SPECIALTY_DEPARTMENTS` table, which must be total over the generators' specialties.
- Executor sizing after the first measured run.
- How the stream part reads the batch-part Silver lookups efficiently: broadcast the id sets, or
  join.
