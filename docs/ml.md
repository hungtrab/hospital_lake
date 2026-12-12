# Spark ML: length-of-stay prediction (P3, optional)

`spark/ml/length_of_stay.py` is a small Spark ML consumer of the Lakehouse
(plan.md Optional E). It shows a working `pyspark.ml` Pipeline end to end. The
model is deliberately simple and is **not** a clinical tool: all data is synthetic.

```text
iceberg.silver.encounters + iceberg.silver.patients
  → features known at admission (department, encounter type, gender, age, hour, weekday)
  → Pipeline: Imputer → StringIndexer → OneHotEncoder → VectorAssembler → LinearRegression
  → TrainValidationSplit over regParam {0, 0.1, 1} × elasticNetParam {0, 0.5}
  → iceberg.gold.length_of_stay_predictions   (full overwrite per run)
  → Trino (sql/trino/ml_queries.sql)
```

- Label: `length_of_stay_hours` of discharged encounters. Still-admitted
  encounters are scored only (`split = 'admitted'`).
- Train/test split is a deterministic hash of `encounter_id` and `ML_SEED`, so
  reruns and repartitioning give the same split. Tuning uses only the train
  split; the best model is refit on all train rows and evaluated once on test.
- Unseen categories are kept (`handleInvalid="keep"`), missing ages are imputed
  with the training median, and negative predictions are clipped to 0.
- The job also reports, without writing them to Gold:
  - a mean-only baseline,
  - a per-`encounter_type` mean predictor (the practical ceiling, see below),
  - a `RandomForestRegressor` on the same features, for comparison.
- The fitted `PipelineModel` is saved to `ML_MODEL_PATH` (default
  `/tmp/models/length_of_stay` in the Compose `spark-ivy` volume) and reloaded
  to check that it gives identical test predictions.
- The row count is checked before the Gold overwrite commits. The job fails
  clearly with fewer than 50 discharged training encounters or an empty test split.

## Run

```bash
make up && make batch          # Silver must exist first
make ml                        # builds hospital-lake/spark:completion (pins numpy for pyspark.ml)
make ml-query                  # three Trino queries over the Gold predictions
```

Environment: `ML_MODEL_PATH`, `ML_SEED` (42), `ML_TEST_FRACTION` (0.2).

## Measured result (local, 2026-12-05)

`make batch PATIENTS=1000 SEED=42` then `make ml` twice, on a fresh Compose project:

| Item | Value |
|---|---|
| Encounters scored | 3,058 (2,447 train, 593 test, 18 admitted) |
| Tuned LinearRegression, test RMSE / MAE / R² | 35.88 h / 17.17 h / 0.7425 |
| Best parameters | `regParam=1.0`, `elasticNetParam=0.5` |
| Per-`encounter_type` mean, test RMSE / R² | 35.88 h / 0.7424 |
| RandomForestRegressor (30 trees, depth 6), test RMSE / R² | 37.28 h / 0.722 |
| Mean-only baseline, test RMSE | 70.95 h |
| Job duration | ≈25 s (`local[1]`) |

Both runs gave the same metrics and left 3,058 rows with one `model_run_id`
(full overwrite, no duplicates). Trino query 1 reproduces the Spark test RMSE.

## Why R² stops at about 0.74

The batch generator draws each stay **uniformly from a fixed range per
`encounter_type`** (`generators/batch_generator/generate.py`, `ENCOUNTER_PROFILES`):
outpatient 0.5–3 h, emergency 2–12 h, inpatient 24–240 h, ICU 24–336 h.
Department is derived from the encounter type and adds no extra signal.

So the best squared-error predictor is the mean of each type's range. With the
generator's type weights (0.40, 0.30, 0.22, 0.08), the variance between type
means is about 4,300 h² of a total of about 5,800 h². The rest is within-type
uniform noise that no admission-time feature can explain. The theoretical
ceiling is therefore R² ≈ 0.74.

The tuned model reaches that ceiling (0.7425 vs 0.7424 for the per-type mean).
It has learned the generator's rule, and no more can be learned from this data.
The random forest does slightly worse because it splits on noise features.

## Limits

- The model file stays in the Spark container volume, not in MinIO (the image
  has no S3A filesystem). Predictions in Iceberg are the shared output.
- Not scheduled and not deployed on Kubernetes; run on demand.

# Long-stay risk with a multilayer perceptron

`spark/ml/los_mlp.py` answers one question for the website assistant: **will this
admission last more than 72 hours?** The stays are copied from real admissions
(`docs/data-model.md`), the patients are simulated. It is not a diagnosis.

```text
iceberg.silver.encounters (inpatient and ICU visits) + silver.patients
  → hash sample (ML_MAX_ROWS, default 200,000 visits), train/test split by day (80/20)
  → long-stay rate of each ICD-10 code in the training rows
  → StringIndexer → OneHotEncoder, Imputer → StandardScaler → VectorAssembler
  → MultilayerPerceptronClassifier, hidden layers 16 and 8
  → iceberg.gold.los_risk_model (one row per run: metrics and the network as JSON)
  → website /api/assistant (spark/ml/mlp_export.py scores the JSON in Python)
```

- **Label:** length of stay over 72 h. A visit still open at the cutoff is a positive
  example once it has lasted more than 72 h and is left out otherwise. Live visits use
  the stay on the simulated clock, so a fast demo or a pause does not change the label;
  an open visit that arrived during fast-forward is left out.
- **Inputs:** visit type, department, sex, age, urgent or planned, the ICD-10 chapter,
  and how often training visits with the same three-character code stayed long (drawn
  towards the average for rare codes). All are known at admission. Labs and vital signs
  are not inputs: the generator simulates them without any link to the stay.
- **Emergency visits that go home are left out.** They never last 72 h; with them the AUC
  looks high without any knowledge of the patient (see the older runs below).
- **Split by day:** days without source data repeat a day of 52 weeks earlier. Train and
  test are split by the day of that 364-day cycle, so a real admission and its repetition
  are never on both sides.
- **Baseline:** the long-stay rate of the training visits with the same visit type and
  department, on the same test visits: ROC AUC, accuracy at 0.5 and Brier score.
- **Export check:** the job scores 500 test visits with the pure-Python scorer and fails
  if a feature differs by more than 1e-9 or a probability by more than 1e-6 from Spark.
- **Stream visits:** the nightly recompute adds the live visits to Silver with
  `_source = 'stream'` and retrains the model every day at 01:17 UTC. Every stream visit is
  kept in the sample; `stream_*` columns hold the metrics of those test visits alone.

How much the inputs can tell was measured on the 423,437 prepared admissions before training
(group averages instead of a network, test days apart from training days, 43.7 % long stays):

| Known at admission | ROC AUC |
|---|---|
| Ward | 0.703 |
| + urgency, age, sex | 0.763 |
| + first letter of the diagnosis code | 0.802 |
| + three-character diagnosis code | 0.847 |

```bash
make ml-mlp                 # Compose, after make batch
make gke-ml                 # GKE, on the existing Silver tables
make gke-schedule-nightly   # GKE: install the daily stream Silver -> Gold -> model run
```

## Measured on GKE with real admissions (2026-12-12)

> **Do not quote these numbers.** A stay with any day in intensive care was placed in the ICU ward from its first hour, so
> the ward told the model something that is only known later. The website uses the corrected model of `docs/stays.md`.

552,499 labelled admissions, of which 156,780 for training and 43,519 for testing (43.7 % long stays in
training); 181 s with 2 executors, model run `d6a881dc0f16`, layers 38, 16, 8, 2.

| Test admissions (43,519) | ROC AUC | Accuracy at 0.5 | Brier score |
|---|---|---|---|
| MLP | 0.834 | 0.750 | 0.164 |
| Rate of the same visit type and department | 0.701 | 0.671 | 0.209 |

The MLP is better than the baseline on all three. It is a little below the group averages with the full
three-character code in the table above (0.847), which were computed on a different test split. No live
visit was in the test split yet. For a 70-year-old woman in internal medicine it gives 69 % for an urgent
pneumonia (J18.9) and 2 % for a planned hernia repair (K40.9); the baseline gives 48 % for both.

## Earlier runs on uniform synthetic data

Until 2026-12-12 the history came from the uniform generator and the inputs were labs and vital
signs instead of the diagnosis.

### Measured on GKE (2026-12-10)

Silver held 8,398,223 labelled bed visits; the hash sample kept 159,587 for
training and 40,105 for testing. One run took 464 s with 3 executors (model run
`51c60f2b77ba`, layers 30, 16, 8, 2).

| Test visits (40,105) | ROC AUC | Accuracy at 0.5 | Brier score |
|---|---|---|---|
| MLP | 0.922 | 0.899 | 0.0805 |
| Rate of the same visit type and department | 0.924 | 0.899 | 0.0799 |

The MLP is **not better** than the baseline. In the batch generator the length
of a visit depends only on its type: emergency visits last 2 to 12 hours (0 of
20,234 test visits were long), inpatient visits 1 to 10 days (77.9 % long) and
ICU visits 1 to 14 days (84.4 % long). The first lab values and vital signs carry
no information about the stay, so the network can at best learn the rate of each
visit type. On real data (MIMIC-IV) these inputs could matter; this was not
measured. The pure-Python scorer reproduced Spark on 500 test visits within
9e-16 (features) and 5e-16 (probability).

A second run on 2026-12-11 (519 s, same sample and split) added precision,
recall and F1 at 0.5 and calibration in ten probability bins:

| Test visits (40,105) | Precision | Recall | F1 |
|---|---|---|---|
| MLP | 0.796 | 0.999 | 0.886 |
| Baseline | 0.796 | 1.000 | 0.887 |

| Predicted probability bin | MLP visits | MLP mean predicted / observed | Baseline visits | Baseline mean predicted / observed |
|---|---|---|---|---|
| 0.0 to 0.1 | 20,234 | 0.000 / 0.000 | 20,234 | 0.000 / 0.000 |
| 0.2 to 0.7 | 316 | 0.66 / 0.80 | 0 | |
| 0.7 to 0.8 | 11,874 | 0.770 / 0.781 | 14,610 | 0.776 / 0.779 |
| 0.8 to 0.9 | 7,681 | 0.835 / 0.820 | 5,261 | 0.844 / 0.844 |

Both models are well calibrated: within each bin the predicted and observed
rates differ by at most 0.015, except the 316 MLP visits between 0.2 and 0.7.
At 0.5 both flag every bed visit, so recall is 1 and precision equals the long
stay rate of bed visits. The MLP spreads the bed visits over more bins than the
baseline but does not separate long from short stays any better (AUC 0.922
against 0.924). For this dataset the per-group rate is enough; the MLP stays
in the website as a demonstration of training in Spark and serving the
network outside Spark, and the page says so.
