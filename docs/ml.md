# Spark ML: length-of-stay prediction (P3, optional)

`spark/ml/length_of_stay.py` is a small Spark ML consumer of the Lakehouse
(plan.md Optional E). It shows a working `pyspark.ml` Pipeline end to end. The
model is deliberately simple and is **not** a clinical tool: all data is synthetic.

```text
iceberg.silver.encounters + iceberg.silver.patients
  → features known at admission (department, encounter type, gender, age, hour, weekday)
  → Pipeline: Imputer → StringIndexer → OneHotEncoder → VectorAssembler → LinearRegression
  → iceberg.gold.length_of_stay_predictions   (full overwrite per run)
  → Trino (sql/trino/ml_queries.sql)
```

- Label: `length_of_stay_hours` of discharged encounters. Still-admitted
  encounters are scored only (`split = 'admitted'`).
- Train/test split is a deterministic hash of `encounter_id` and `ML_SEED`, so
  reruns and repartitioning give the same split.
- Unseen categories are kept (`handleInvalid="keep"`), missing ages are imputed
  with the training median, and negative predictions are clipped to 0.
- The fitted `PipelineModel` is saved to `ML_MODEL_PATH` (default
  `/tmp/models/length_of_stay` in the Compose `spark-ivy` volume) and reloaded
  to check that it gives identical test predictions.
- The job fails clearly with fewer than 50 discharged training encounters or an
  empty test split.

## Run

```bash
make up && make batch          # Silver must exist first
make ml                        # builds hospital-lake/spark:completion (numpy for pyspark.ml)
make ml-query                  # three Trino queries over the Gold predictions
```

Environment: `ML_MODEL_PATH`, `ML_SEED` (42), `ML_TEST_FRACTION` (0.2).

## Measured result (local, 2026-12-05)

`make batch PATIENTS=1000 SEED=42` then `make ml`, on a fresh Compose project:

| Item | Value |
|---|---|
| Encounters scored | 3,058 (2,447 train, 593 test, 18 admitted) |
| Test RMSE / MAE | 36.07 h / 17.54 h |
| Baseline RMSE (predict training mean) | 70.95 h |
| Test R² | 0.74 |
| Job duration | ≈15 s (`local[1]`) |

A second `make ml` run gave the same metrics and still 3,058 rows with one
`model_run_id` (full overwrite, no duplicates). Trino query 1 reproduces the
Spark test RMSE. These numbers describe the synthetic generator, where stay
length depends mainly on department, not real hospital behaviour.

## Limits

- The model file stays in the Spark container volume, not in MinIO (the image
  has no S3A filesystem). Predictions in Iceberg are the shared output.
- Not scheduled and not deployed on Kubernetes; run on demand.
