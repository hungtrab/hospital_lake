-- Adds the synthetic display identity (generators/identity.py) to existing
-- patient tables (Iceberg schema evolution). scripts/migrate_patient_identity.py
-- then backfills rows whose full_name is NULL with the same deterministic values
-- the generators now write, so re-ingesting an existing batch ID still matches
-- and old/new copies of a patient do not conflict in Silver.
-- Compose: `make migrate-patient-identity`. Kubernetes: run the same script
-- once with the batch image before the next pipeline run, or reset the catalog.
-- The script skips columns that already exist and rows already filled.
ALTER TABLE iceberg.bronze.patients_raw ADD COLUMN full_name STRING AFTER city;
ALTER TABLE iceberg.bronze.patients_raw ADD COLUMN national_id STRING AFTER full_name;
ALTER TABLE iceberg.silver.patients ADD COLUMN full_name STRING AFTER city;
ALTER TABLE iceberg.silver.patients ADD COLUMN national_id STRING AFTER full_name;
