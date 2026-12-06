-- Adds the synthetic display identity (generators/identity.py) to existing
-- patient tables. Iceberg schema evolution: metadata-only, existing rows read
-- the new columns as NULL until Silver is rebuilt or Bronze re-ingested.
-- Run once per catalog with `make migrate-patient-identity`; the script skips
-- columns that already exist.
ALTER TABLE iceberg.bronze.patients_raw ADD COLUMN full_name STRING AFTER city;
ALTER TABLE iceberg.bronze.patients_raw ADD COLUMN national_id STRING AFTER full_name;
ALTER TABLE iceberg.silver.patients ADD COLUMN full_name STRING AFTER city;
ALTER TABLE iceberg.silver.patients ADD COLUMN national_id STRING AFTER full_name;
