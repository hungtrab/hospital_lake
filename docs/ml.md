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
admission last more than 72 hours?** It is an illustration on synthetic data,
not a diagnosis.

```text
iceberg.silver.encounters (emergency, inpatient, ICU visits) + silver.patients
  + first value of each of 7 lab tests (silver.lab_results) + first vital signs (silver.vitals)
  → hash sample (ML_MAX_ROWS, default 200,000 visits), hash train/test split (80/20)
  → StringIndexer → OneHotEncoder, Imputer → StandardScaler → VectorAssembler
  → MultilayerPerceptronClassifier, hidden layers 16 and 8
  → iceberg.gold.los_risk_model (one row per run: metrics and the network as JSON)
  → website /api/assistant (spark/ml/mlp_export.py scores the JSON in Python)
```

- **Label:** length of stay over 72 h. A visit still open at the cutoff
  (`GOLD_AS_OF`) is a positive example once it has lasted more than 72 h and is
  left out otherwise, because its label is not known yet. A discharge after the
  cutoff is not used.
- **Inputs:** visit type, department, gender, age at admission, the first value
  of glucose, haemoglobin, white cells, sodium, potassium, creatinine and lactate,
  and the first heart rate, SpO2, blood pressure and temperature. Nothing that
  depends on the length of the visit (number of tests, discharge time) is used.
- **Baseline:** the long-stay rate of the training visits with the same visit
  type and department. The MLP is reported next to it on the same test visits:
  ROC AUC, accuracy at 0.5 and Brier score.
- **Export check:** the job scores 500 test visits with the pure-Python scorer
  and fails if a feature differs by more than 1e-9 or a probability by more
  than 1e-6 from Spark.
- **Stream visits:** the nightly recompute (`spark/batch/nightly_recompute.py`)
  adds the realtime visits to Silver with `_source = 'stream'` and retrains the
  model every day at 01:17 UTC with the cutoff 00:00 UTC. Every stream visit is
  kept in the sample. The model row also records `stream_test_rows`,
  `stream_mlp_auc`, `stream_mlp_brier` and `stream_baseline_auc` on the stream
  visits of the test split alone (NULL when there are none, or AUC NULL when
  they all have one label). Visits from the live simulator have no gender
  (`UNKNOWN`, except returning legacy patients and the older event_models
  data), only glucose among the labs, and near-constant triage vital signs, so
  they carry even less signal than the batch visits. First GKE run
  (2026-12-12, model run `988333491bdb`): on the 1,580 stream visits of the
  test split, MLP AUC 0.478 and Brier 0.248, baseline AUC 0.505, so the model
  has no signal on live visits yet. On the whole test split (41,668 visits),
  MLP AUC 0.921 against 0.913 for the baseline.

```bash
make ml-mlp                 # Compose, after make batch
make gke-ml                 # GKE, on the existing Silver tables
make gke-schedule-nightly   # GKE: install the daily stream Silver -> Gold -> model run
```

## Measured on GKE (2026-12-10)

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
