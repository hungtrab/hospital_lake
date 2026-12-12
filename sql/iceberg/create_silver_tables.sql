-- Spark SQL, Iceberg format v2. Silver is fully recomputed from Bronze by
-- spark/batch/bronze_to_silver.py; every table carries lineage columns
-- _bronze_batch_id (earliest Bronze batch containing the record) and
-- _processed_at (Silver run time), and _source: 'batch' (or NULL, rows written
-- before the column existed) for rows cleaned from the batch Bronze tables,
-- 'stream' for rows the nightly recompute cleaned from bronze.stream_events_raw.
-- Each part overwrites only its own rows (see bronze_to_silver.run).
CREATE NAMESPACE IF NOT EXISTS iceberg.silver;

CREATE TABLE IF NOT EXISTS iceberg.silver.patients (
    patient_id STRING,
    gender STRING,
    birth_year INT,
    city STRING,
    full_name STRING,
    national_id STRING,
    created_at TIMESTAMP_LTZ,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Monthly partitions: ~20 months of demo history; daily partitions would
-- produce hundreds of tiny files at development scale (AGENTS.md §46).
CREATE TABLE IF NOT EXISTS iceberg.silver.encounters (
    encounter_id STRING,
    patient_id STRING,
    encounter_type STRING,
    department STRING,
    admission_time TIMESTAMP_LTZ,
    discharge_time TIMESTAMP_LTZ,
    status STRING,
    length_of_stay_hours DOUBLE,
    diagnosis_code STRING,
    urgent BOOLEAN,
    sim_admission_time TIMESTAMP_LTZ,
    sim_speed INT,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (months(admission_time))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Rejected Bronze records for every Silver entity, with traceable reasons.
CREATE TABLE IF NOT EXISTS iceberg.silver.quarantine (
    entity STRING,
    record_key STRING,
    reason_codes ARRAY<STRING>,
    raw_record STRING,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (entity)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Monthly partitions avoid sparse daily/hourly files at demo scale.
CREATE TABLE IF NOT EXISTS iceberg.silver.lab_results (
    lab_result_id STRING,
    patient_id STRING,
    encounter_id STRING,
    test_code STRING,
    test_name STRING,
    result_value DOUBLE,
    unit STRING,
    reference_low DOUBLE,
    reference_high DOUBLE,
    is_abnormal BOOLEAN,
    measured_at TIMESTAMP_LTZ,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (months(measured_at))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Monthly partitions avoid sparse daily/hourly files at demo scale.
CREATE TABLE IF NOT EXISTS iceberg.silver.bed_events (
    event_id STRING,
    patient_id STRING,
    encounter_id STRING,
    department STRING,
    bed_id STRING,
    event_type STRING,
    event_time TIMESTAMP_LTZ,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (months(event_time))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Monthly partitions avoid sparse daily/hourly files at demo scale.
CREATE TABLE IF NOT EXISTS iceberg.silver.medications (
    medication_id STRING,
    patient_id STRING,
    encounter_id STRING,
    drug_name STRING,
    dose DOUBLE,
    dose_unit STRING,
    route STRING,
    start_time TIMESTAMP_LTZ,
    end_time TIMESTAMP_LTZ,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (months(start_time))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Monthly partitions avoid sparse daily/hourly files at demo scale.
CREATE TABLE IF NOT EXISTS iceberg.silver.vitals (
    measurement_id STRING,
    patient_id STRING,
    encounter_id STRING,
    heart_rate INT,
    spo2 DOUBLE,
    systolic_bp INT,
    diastolic_bp INT,
    temperature DOUBLE,
    measured_at TIMESTAMP_LTZ,
    _bronze_batch_id STRING,
    _processed_at TIMESTAMP_LTZ,
    _source STRING
) USING iceberg
PARTITIONED BY (months(measured_at))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');
