-- Adds the diagnosis and the urgency of a visit to existing encounter tables
-- (history from real admissions, generators/hospital_model.py). Old rows read NULL.
-- Applied with the other files of this directory by `make migrate-patient-identity`.
ALTER TABLE iceberg.bronze.encounters_raw ADD COLUMN diagnosis_code STRING AFTER status;
ALTER TABLE iceberg.bronze.encounters_raw ADD COLUMN urgent BOOLEAN AFTER diagnosis_code;
ALTER TABLE iceberg.silver.encounters ADD COLUMN diagnosis_code STRING AFTER length_of_stay_hours;
ALTER TABLE iceberg.silver.encounters ADD COLUMN urgent BOOLEAN AFTER diagnosis_code;
