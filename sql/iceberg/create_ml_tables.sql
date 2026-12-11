-- Spark SQL, Iceberg format v2. Written by spark/ml/length_of_stay.py with a
-- full-table overwrite per run, so reruns replace the previous model's rows.
-- split: train / test (discharged, used to fit or evaluate) or admitted
-- (still in hospital, scored only, actual_length_of_stay_hours is null).
-- No semicolons in comments: the job splits this file on them.
-- Synthetic-data estimates for pipeline demonstration, not clinical advice.
CREATE TABLE IF NOT EXISTS iceberg.gold.length_of_stay_predictions (
    encounter_id STRING,
    department STRING,
    encounter_type STRING,
    admission_time TIMESTAMP_LTZ,
    split STRING,
    actual_length_of_stay_hours DOUBLE,
    predicted_length_of_stay_hours DOUBLE,
    model_run_id STRING,
    trained_at TIMESTAMP_LTZ
) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- One row per run of spark/ml/los_mlp.py (appended): held-out metrics of the
-- network and of the baseline (long-stay rate per visit type and department),
-- and the fitted network as JSON for the website assistant.
CREATE TABLE IF NOT EXISTS iceberg.gold.los_risk_model (
    model_run_id STRING,
    long_stay_hours DOUBLE,
    train_rows BIGINT,
    test_rows BIGINT,
    positive_rate DOUBLE,
    mlp_auc DOUBLE,
    mlp_accuracy DOUBLE,
    mlp_brier DOUBLE,
    baseline_auc DOUBLE,
    baseline_accuracy DOUBLE,
    baseline_brier DOUBLE,
    layers STRING,
    model_json STRING,
    trained_at TIMESTAMP_LTZ,
    stream_test_rows BIGINT,
    stream_mlp_auc DOUBLE,
    stream_mlp_brier DOUBLE,
    stream_baseline_auc DOUBLE
) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')
