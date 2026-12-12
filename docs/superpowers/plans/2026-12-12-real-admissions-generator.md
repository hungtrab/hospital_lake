# Real-admissions generator: implementation plan

**Goal:** history and live data come from one hospital model built on real Brazilian admissions, the
MLP learns from diagnosis and urgency, and the same model drives the load tests.

**Spec:** `docs/superpowers/specs/2026-12-12-hospital-generator-design.md` (approved by TV4 on 2026-12-12,
with one source and the live part restarted at the switch). Executed in the main session, test first.

## Global constraints

- Source data and prepared rows never reach a teammate's computer or Git. Tests use made-up rows.
- The speed buttons (x1, x200, x500, pause) keep their behaviour; their present tests must not change.
- `event_time` stays the wall clock. Field names of existing tables and events do not change; new ones are added.
- Demo tables on GKE are replaced only after the checks of task 6.
- Everything simulated is named as simulated. The hospital is not presented as Vietnamese.

## Review focus

- A template day with no admissions, or a date outside the prepared range: replay 52 weeks earlier, never an empty day.
- Old Silver rows and old events without the new fields: null, not a failure.
- A speed change or a pause during a stay: the stay in simulated time is unchanged.
- The same arguments twice: the same rows.
- A ward with no free bed: the visit waits, it is not lost.

## Tasks

### 1. Prepare the real admissions — `generators/real_admissions/`

`dbc.py` (unpack, records) and `prepare.py` (Spark job). Output:
`s3a://warehouse/_reference/real_admissions/admissions/*.parquet`, columns `hospital, admitted_on, stay_days,
age, gender, diagnosis_code, department, urgent`. Tests: `tests/unit/test_real_admissions.py`.

### 2. The shared model — `generators/hospital_model.py`

- `Template(admitted_on, stay_days, age, gender, diagnosis_code, department, urgent)`
- `Templates.load(path)`, `Templates.source_day(day) -> date`, `Templates.of_day(day) -> list[Template]`
- `day_plan(templates, day, seed, scale=1) -> list[Visit]`: admissions from the templates, plus simulated
  emergency and outpatient visits (13.6 % of all visits are admissions), each with an arrival time.
- `diagnosis_group(code) -> str`: ICD-10 chapter, shared by the generator and the MLP.
- Tests: exact template facts survive; weekday curve follows the templates; replay after the last day;
  determinism; `scale=2` doubles the visits; no empty day.

### 3. History — `generators/batch_generator/`, `spark/batch/`

- `history.py`: `generate_days(templates, first_day, last_day, seed, id_prefix, scale)` returns the six entities in
  the present Arrow schemas; visits still open at the end stay `admitted`; the defects of `inject_defects` apply.
- `encounters` gets nullable `diagnosis_code STRING` and `urgent BOOLEAN` in the Arrow, Bronze and Silver schemas
  (`spark/common/schema_evolution.py` adds them to existing tables).
- `generate_distributed.py`: shards are ranges of days. `run_pipeline.py --real-admissions <uri>`.
- The uniform generator stays for unit tests, the Demo page and small local runs.

### 4. MLP — `spark/ml/los_mlp.py`, `mlp_export.py`, website assistant

Inputs: visit type, department, gender, diagnosis group, urgent, age. Labs and vital signs leave the inputs.
The assistant's form gets the two new fields. Tests: export parity, rows without a diagnosis, old models.

### 5. Live — `generators/stream_generator/`, `stream_silver_input.py`, Gold

- Profile `sao-paulo-v1`: arrivals and admissions from `day_plan`; resource queues as now.
- `wall_event` adds `sim_time` and `sim_speed` to the payload; the journey itself is unchanged.
- Silver keeps `sim_admission_time`, `sim_discharge_time`, `sim_speed`; the MLP label uses the simulated stay.
- Daily history leaves out visits that arrived at a speed above 1.
- Tests: the stay is equal at x1 and x200, through a pause and a speed change.

### 6. GKE switch

Build the new tables beside the old ones, run the checks of the spec, hand over the open visits, switch, then
remove the old tables. Beds per ward come from the peak occupancy of the source (`GOLD_BED_CAPACITIES`).

### 7. Load tests — `scripts/load_test.py`

Temporary catalog, storage path and topic; x1, x2, x5 for batch; rising events per second for the stream; JSON and
Markdown report; everything removed at the end.
