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
