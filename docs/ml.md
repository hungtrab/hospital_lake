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
