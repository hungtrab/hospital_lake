# Nightly Recompute of the Stream Part — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:**
- Every night, rebuild the stream part of Silver from the raw stream events, with the batch rules.
- Then recompute batch Gold from all of Silver and retrain the long-stay MLP, as a
  `ScheduledSparkApplication` on GKE.

**Architecture:**
- A new adapter turns `bronze.stream_events_raw` into Bronze-shaped frames per Silver entity.
- `bronze_to_silver` gains a `stream` part. Silver rows carry `_source`; each part overwrites only
  its own rows, and handed-over legacy encounters move from the batch part to the stream part.
- A driver runs stream Silver → Gold → MLP in one session with `GOLD_AS_OF` = 00:00 UTC of the run
  day.

**Tech Stack:** PySpark 3.5.5, Iceberg 1.9.0 (Spark 3.5 runtime), Spark operator 2.4.0
(`ScheduledSparkApplication`), Trino (website), plain JS (website).

**Spec:** `docs/superpowers/specs/2026-12-12-nightly-recompute-design.md`

## Global Constraints

- Stream raw input is `iceberg.bronze.stream_events_raw`. `raw_payload` is the JSON envelope
  `{event_id, event_type, event_time, source, version, payload}`. Keep `event_time < cutoff`;
  deduplicate on `event_id`.
- Cutoff = 00:00 UTC of the run date; `--cutoff` overrides it.
- Lineage of adapter rows:
  - `_source='stream'`;
  - `_batch_id='stream-<cutoff date YYYY-MM-DD>'`;
  - `_event_id` = the stream event id;
  - `_schema_version` from the envelope;
  - `_ingested_at` from the raw row.
- Silver `_source`: NULL or `'batch'` means the batch part, `'stream'` the stream part.
  - The stream mode overwrites only `_source = 'stream'` rows (quarantine: those and
    `entity = <entity>`).
  - The batch mode overwrites only `_source IS NULL OR _source = 'batch'`.
- Handover: an `ADMISSION` with `handover_from = 'legacy'` makes the stream row replace the batch
  row of the same `encounter_id`.
  - The stream mode deletes those batch rows.
  - The batch mode skips encounter ids present in the stream part.
- `gender` and `birth_year` may be NULL only when `_source = 'stream'`.
- Glucose `mmol/L` → `mg/dL` factor `18.016` (value, `reference_low`, `reference_high`).
- Bed event types: `BED_ASSIGNED → assigned`, `TRANSFER → transferred`, `BED_RELEASED → released`.
- Manual undo: drop encounters whose `DISCHARGE` has `correction='admission_entered_in_error'`
  (with their clinical rows). Drop `TRANSFER`s with `correction='transfer_entered_in_error'`
  together with the transfer they undo (the previous TRANSFER of that encounter). No quarantine;
  log the counts.
- Schedule `17 1 * * *` UTC, `concurrencyPolicy: Forbid`, `OnFailure` with 1 retry; 2 executors ×
  1 core; image pinned by git SHA tag (never `:completion`, which the running stream uses).
- No runtime number in any doc until measured.
  - Previously measured on GKE, from SparkApplication status: full batch 85 min (2026-12-06),
    `hospital-gold` 11 min, `hospital-ml` 10 min.
- Logging per AGENTS.md §25: one JSON line per step.
- Authorship: commit as `frichickens`; no AI trailer or footer (AGENTS.md §31). Do not touch
  speed-layer code.

## Review Focus

- A stream encounter id that also exists in batch Silver but is **not** a handover must not
  silently replace or duplicate the batch row. It is quarantined with `KEY_EXISTS_IN_BATCH`
  (Task 2 test).
- A full batch rerun after nightly runs keeps every stream row and does not resurrect batch rows of
  handed-over encounters (Task 2 test).
- A night with zero new stream events (paused simulator) still succeeds: empty frames, Gold and
  model recomputed (Task 4 test).
- Late events with `event_time < cutoff` that arrive after a run are picked up by the next run,
  because each run rebuilds the whole stream part (Task 1 test: rebuild is a pure function of raw
  plus cutoff).
- Iceberg overwrite by filter fails if one data file mixes sources. Stream and batch rows are
  always written by separate commits, so every file holds one source (Task 2 test on a real local
  Iceberg table).

---

### Task 1: Stream adapter

**Files:**
- Create: `spark/batch/stream_silver_input.py`
- Modify: `spark/common/normalization.py` (add `SPECIALTY_DEPARTMENTS`)
- Test: `tests/unit/test_stream_silver_input.py`

**Interfaces:**
- Produces:
  - `SPECIALTY_DEPARTMENTS: dict[str, str]`: Vietnamese specialty → a value of
    `CANONICAL_DEPARTMENTS`. It must be total over every specialty string `provincial.py` and
    `hanoi_mix.py` can emit.
  - `stream_frames(raw, cutoff: datetime, batch_patient_ids) -> StreamFrames`, where `raw` has the
    `bronze.stream_events_raw` columns and `batch_patient_ids` is a one-column (`patient_id`)
    DataFrame.
  - `StreamFrames`: a frozen dataclass with one DataFrame per Silver entity name (`patients`,
    `encounters`, `lab_results`, `bed_events`, `medications`, `vitals`), each with exactly the
    columns of the matching `bronze.*_raw` table, plus:
    - `handover_ids` (a DataFrame of `encounter_id`);
    - `report: dict` with keys `raw_rows`, `duplicate_events`, `rows_<entity>`,
      `dropped_corrections`, `handover_encounters`.
  - Encounter rows carry an extra boolean `_handover` column, which Task 2 drops before the write.

- [ ] **Step 0: Test environment.** Install `pyspark==3.5.5 pyarrow==15.0.2 numpy==1.24.4` into
  the WSL test venv (`~/.cache/hl-test-venv`) and check `java -version` (8, 11 or 17). Expected:
  `python -c "import pyspark"` works in that venv.
- [ ] **Step 1: Write the failing tests.** Build raw rows from real generator output where
  possible (`provincial` visit events serialised with `json.dumps` into `raw_payload` bytes), plus
  hand-made manual and handover events.
  - `test_every_generator_specialty_maps`: collect every specialty constant in `provincial.py`
    clinics and `hanoi_mix.py`; each is a key of `SPECIALTY_DEPARTMENTS`, with a value in
    `CANONICAL_DEPARTMENTS`.
  - `test_outpatient_visit`: an outpatient visit becomes:
    - one encounter: `encounter_type='outpatient'`; `admission_time` = `CONSULTATION_STARTED`
      time; `discharge_time` = `OUTPATIENT_COMPLETED` time; `status='discharged'`; `department` =
      the mapped specialty;
    - one patient: `gender` NULL; `birth_year = year - age_years`;
    - one vital row.
  - `test_inpatient_visit_open_at_cutoff`: `ADMISSION` before the cutoff, `DISCHARGE` after →
    `discharge_time` NULL, `status='admitted'`, `encounter_type` and `department` from the
    `ADMISSION`, `admission_time` = `ADMISSION` time; bed rows `assigned`, but `released`
    excluded.
  - `test_glucose_converted`: 5.2 mmol/L → `round(5.2*18.016, 2)` mg/dL, unit `mg/dL`, reference
    range converted.
  - `test_duplicates_and_cutoff`: the same `event_id` twice → one row,
    `report['duplicate_events']==1`; an event at exactly the cutoff is excluded.
  - `test_unknown_specialty_kept_for_quarantine`: specialty `'Khoa lạ'` → encounter `department`
    is `'Khoa lạ'` (Silver will quarantine it), not dropped.
  - `test_undone_manual_admission_dropped`: a `MAN-` visit whose `DISCHARGE` carries the
    correction → no encounter, no clinical rows, `dropped_corrections==1`.
  - `test_handover_uses_legacy_admission_time`: an `ADMISSION` with `handover_from='legacy'` →
    `admission_time = legacy_admission_time`, `_handover` true, id in `handover_ids`.
  - `test_returning_batch_patient_not_emitted`: a `patient_id` present in `batch_patient_ids` → no
    patients row.
  - `test_lineage_columns`: `_source='stream'`, `_batch_id='stream-2026-12-12'`, `_event_id` set,
    `_schema_version==1`.
  - `test_rebuild_is_pure`: two calls on the same input and cutoff give equal collected rows.
- [ ] **Step 2: Run** `wsl_test.sh tests/unit/test_stream_silver_input.py` → FAIL (module
  missing).
- [ ] **Step 3: Implement.**
  - Parse with `from_json` against an envelope schema whose payload is `MAP<STRING,STRING>`; cast
    per field.
  - Group per `encounter_id` with conditional aggregates (`min` of the time per event type).
  - Read `legacy_admission_time` from the handover `ADMISSION` payload.
- [ ] **Step 4: Run** the same command → PASS; the existing `tests/unit/test_bronze_to_silver.py`
  is still PASS.
- [ ] **Step 5: Commit** — `feat(batch): shape raw stream events like the batch Bronze tables`

---

### Task 2: Silver source label, stream part, handover

**Files:**
- Modify: `spark/batch/bronze_to_silver.py`, `sql/iceberg/create_silver_tables.sql` (`_source
  STRING` on every table)
- Create: `spark/common/schema_evolution.py` (`add_missing_columns`)
- Test: `tests/unit/test_bronze_to_silver_parts.py` (local Iceberg hadoop catalog,
  `iceberg-spark-runtime-3.5_2.12:1.9.0` from `spark.jars.packages`)

**Interfaces:**
- Consumes: Task 1 `stream_frames`, `StreamFrames`.
- Produces:
  - `add_missing_columns(spark, table: str, columns: dict[str, str]) -> list[str]`: adds the
    missing columns, returns the added names, idempotent.
  - `run(spark, entity_names=ENTITY_NAMES, catalog='iceberg', part='batch', cutoff=None) -> list[dict]`
    - `part='stream'` requires `cutoff` and reads Task 1 frames instead of `bronze.*_raw`.
    - Every report gains `part`.
    - Stream reports add the adapter report under `adapter`.
  - New rule codes:
    - `KEY_EXISTS_IN_BATCH`: stream part, key present in batch-part Silver, not a handover;
    - the required-column check for `gender`/`birth_year` is waived when `_source = 'stream'`.

- [ ] **Step 1: Write the failing tests** on a temporary local Iceberg warehouse with batch Silver
  rows already written (`_source` NULL, as old data is).
  - `test_stream_part_keeps_batch_rows`: run the stream part → batch rows unchanged, stream rows
    have `_source='stream'`.
  - `test_stream_rerun_replaces_only_stream_rows`: run twice with different raw → only the second
    run's stream rows remain.
  - `test_batch_rerun_keeps_stream_rows`: after a stream run, `run(part='batch')` → stream rows
    still there; batch rows have `_source='batch'`.
  - `test_handover_replaces_batch_row`: a batch encounter `E000000001` open, plus a stream
    handover for it → exactly one row with `_source='stream'` and `legacy_admission_time`; a
    following batch rerun still leaves exactly one row.
  - `test_colliding_non_handover_is_quarantined`: a stream encounter whose id exists in batch
    without handover → `silver.quarantine` row with `KEY_EXISTS_IN_BATCH`, `_source='stream'`;
    the batch row is unchanged.
  - `test_stream_patient_without_gender_is_valid` and
    `test_batch_patient_without_gender_is_still_quarantined`.
  - `test_add_missing_columns_idempotent`.
- [ ] **Step 2: Run** `wsl_test.sh tests/unit/test_bronze_to_silver_parts.py` → FAIL.
- [ ] **Step 3: Implement.**
  - `valid` and `quarantine` get `F.lit(part).alias("_source")`.
  - Writes use
    `overwrite((F.col("_source").isNull()) | (F.col("_source") == "batch"))` for the batch part
    and `overwrite(F.col("_source") == "stream")` for the stream part.
  - Quarantine adds `& (entity == name)`.
  - Handover batch rows are removed with
    `DELETE FROM … WHERE (_source IS NULL OR _source='batch') AND encounter_id IN (<ids>)`, a
    row-level delete committed right before the stream overwrite. *Ruling against the spec's
    "same commit": Iceberg's overwrite-by-filter cannot drop part of a data file.*
  - The batch part filters out encounter ids present with `_source='stream'` before `assess`.
  - `run()` calls `add_missing_columns` for `_source` on each target, so no manual migration is
    needed on GKE.
  - `main()` gets `--part {batch,stream}` and `--cutoff`.
- [ ] **Step 4: Run** the new tests plus `tests/unit/test_bronze_to_silver.py` → PASS.
- [ ] **Step 5: Commit** — `feat(batch): keep a stream part in Silver next to the batch part`

---

### Task 3: Gold and MLP as callables; stream visits in the model

**Files:**
- Modify: `spark/batch/silver_to_gold.py`, `spark/ml/los_mlp.py`, `sql/iceberg/create_ml_tables.sql`
- Test: `tests/unit/test_length_of_stay.py` (extend) or new `tests/unit/test_los_mlp_stream.py`

**Interfaces:**
- Produces:
  - `silver_to_gold.run(spark, *, catalog: str, as_of: datetime, beds_per_1000: float | None,
    bed_capacities: dict | None) -> dict`: the existing work, without creating or stopping a
    session. `main()` keeps its behaviour by calling it.
  - `los_mlp.run(spark, args, run_id)` keeps its name.
    - `sample_and_split` gains `always_include` (a Column; default none). `run` passes
      `F.col("_source") == "stream"` when the column exists.
    - The model row gains `stream_test_rows BIGINT, stream_mlp_auc DOUBLE, stream_mlp_brier DOUBLE,
      stream_baseline_auc DOUBLE`. They are NULL when the test split has no stream visit, or only
      one class (AUC undefined).
    - Columns are added to `gold.los_risk_model` with `add_missing_columns`.
- [ ] **Step 1: Write the failing tests.**
  - `test_stream_visits_always_sampled`: with `max_rows` tiny, every `_source='stream'` visit is
    in the sample.
  - `test_stream_metrics_null_without_stream_test_rows`.
  - `test_stream_metrics_present`: a small frame with stream visits of both labels in test →
    `stream_test_rows > 0`, AUC within [0, 1].
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.**
  - `labelled_visits` carries `_source` through (`coalesce(_source, 'batch')`).
  - Stream metrics reuse `classification_metrics` on `scored.where(_source = 'stream')`.
- [ ] **Step 4: Run** the new and existing ML and Gold tests → PASS.
- [ ] **Step 5: Commit** — `feat(ml): train on every stream visit and report stream-only metrics`

---

### Task 4: Nightly driver, schedule, website, docs

**Files:**
- Create: `spark/batch/nightly_recompute.py`, `infra/k8s/spark/nightly-recompute.yaml`
  (`ScheduledSparkApplication`, same `spec.template` fields as `hospital-batch.yaml`)
- Modify:
  - `dashboard/hospital/data_issues.py`: the `silver.quarantine` source is `stream` when
    `_source='stream'`;
  - `dashboard/hospital/server.py` (`freshness`): `batch_gold` and `model` get
    `cadence='nightly'`, `schedule=NIGHTLY_SCHEDULE` env (default `17 1 * * *`) and `next`;
  - `dashboard/hospital/static/flow-freshness.js`, `i18n.js` (`fresh.nightly`, en/vi);
  - `flow-steps.js`: batch script step 1 and speed step 7, one sentence each in en/vi saying the
    batch layer rebuilds the stream part every night;
  - `sitemap.md`, `docs/ml.md`, `docs/demo-guide-vi.md`, `docs/gke.md`.
- Test: `tests/unit/test_nightly_recompute.py`, `tests/unit/test_data_issues.py` (extend),
  `tests/unit/test_web_freshness*.py` or the existing server test (extend), `node --test`
  (`flow.test.mjs` still green), fixture e2e.

**Interfaces:**
- Produces: `nightly_recompute.main(argv) -> int`.
  - Arguments: `--cutoff` (ISO, default 00:00 UTC today), `--catalog`, `--skip-ml`.
  - Steps:
    1. `bronze_to_silver.run(part='stream', cutoff)`;
    2. `silver_to_gold.run(as_of=cutoff)`;
    3. `los_mlp.run(..., as_of=cutoff)`.
  - It logs one JSON line per step with its duration, stops the session once, and exits non-zero
    on any failure.
  - `next_daily_run(schedule: str, now: datetime) -> datetime` lives next to `next_hourly_run` in
    `server.py`'s helpers (same module).
- [ ] **Step 1: Write the failing tests.**
  - `test_default_cutoff_is_midnight_utc`: 2026-12-12T01:17Z → 2026-12-12T00:00Z.
  - `test_steps_run_in_order_and_stop_once` (monkeypatched step functions).
  - `test_empty_stream_night_succeeds`: the adapter returns empty frames and the run still calls
    Gold and the MLP.
  - `test_failure_exits_nonzero_and_skips_later_steps`.
  - Data issues: a quarantine row with `_source='stream'` is grouped under source `stream`.
  - Freshness: `batch_gold` has `cadence='nightly'` and `next` = the next 01:17 UTC.
  - Manifest: `yaml.safe_load` of `nightly-recompute.yaml` has `kind: ScheduledSparkApplication`,
    `schedule: "17 1 * * *"`, `concurrencyPolicy: Forbid`, `mainApplicationFile` ending in
    `spark/batch/nightly_recompute.py`, and 2 executor instances.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement**, docs included. No runtime numbers yet; Task 5
  fills them in.
- [ ] **Step 4: Run** the unit tests in WSL;
  `cd dashboard/hospital && node --test i18n.test.mjs worker.test.mjs flow.test.mjs`; fixture e2e
  → PASS.
- [ ] **Step 5: Commit** — `feat(batch): schedule the nightly recompute and show it on the website`

---

### Task 5: Ship to GKE, first measured run

- [ ] **Step 1: Branch and PR.**
  - Push `feat/tv4-nightly-recompute` and open a PR (what, why, how to run, tests).
  - State: "§33 audit skipped at the teammate's request", and that a final whole-branch review was
    done.
  - Merge to `main`.
- [ ] **Step 2: Build the Spark image with kaniko in the cluster**, the same way as
  `deploy_web.sh`:
  - context: `git archive <merge-sha> spark generators sql scripts infra/docker/spark`;
  - dockerfile `infra/docker/spark/Dockerfile`;
  - destination `…/hospital-lake/spark:<merge-sha>` only.
  - Raise kaniko's memory limit if the Ivy resolution needs it.
  - Expected: "Pushed …spark:<sha>".
- [ ] **Step 3: Deploy.**
  - Apply `nightly-recompute.yaml` with the image set to `spark:<merge-sha>`.
  - Set `NIGHTLY_SCHEDULE` in `hospital-web-config` if it is not defaulted.
  - Redeploy the web and api (`deploy_web.sh <sha> all`).
- [ ] **Step 4: Trigger one run now.** Create a one-off `SparkApplication` from the scheduled
  template (`nightly-recompute-manual-<date>`). Wait until COMPLETED, then record from the
  driver's JSON lines:
  - duration per step;
  - rows per entity;
  - handover count;
  - nodes before and after.
- [ ] **Step 5: Verify with Trino:**
  - `SELECT count(*) FROM iceberg.silver.encounters WHERE _source='stream'` > 0;
  - `max(date)` of `gold.department_daily_metrics` = the cutoff day − 1;
  - `department_daily_unified` shows `batch` for yesterday;
  - the newest `los_risk_model` row has `stream_test_rows`;
  - the website shows a new model `trained_at`, and the freshness table shows the nightly next
    run.
  - Run the live e2e.
- [ ] **Step 6: Record** the measured numbers in `docs/gke.md` (and `docs/ml.md` for the model
  metrics). Commit `docs: record the first nightly recompute on GKE` through a small PR, then
  merge.
