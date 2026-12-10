-- Descriptions shown by DESCRIBE / SHOW CREATE TABLE in Trino and Spark.
-- Applied by spark/batch/silver_to_gold.py after each Gold run (idempotent).

COMMENT ON TABLE iceberg.silver.patients IS 'One row per synthetic patient, validated and deduplicated from bronze.patients_raw. Key: patient_id.';
COMMENT ON TABLE iceberg.silver.encounters IS 'Hospital visits (admission to discharge), canonical department names, UTC times. Key: encounter_id. Source of the Gold visit metrics.';
COMMENT ON TABLE iceberg.silver.lab_results IS 'Lab results with reference range and abnormal flag. Key: lab_result_id.';
COMMENT ON TABLE iceberg.silver.bed_events IS 'Bed assignments, transfers and releases. Source of occupancy in Gold.';
COMMENT ON TABLE iceberg.silver.medications IS 'Medication orders per encounter. Used by the optional ML job.';
COMMENT ON TABLE iceberg.silver.vitals IS 'Vital sign measurements per encounter. Used by the optional ML job.';
COMMENT ON TABLE iceberg.silver.quarantine IS 'Rows rejected by Silver validation, with the reason code and the raw row as JSON.';

ALTER TABLE iceberg.silver.encounters ALTER COLUMN department COMMENT 'Canonical department code (ICU, CARDIOLOGY, ...)';
ALTER TABLE iceberg.silver.encounters ALTER COLUMN length_of_stay_hours COMMENT 'Discharge minus admission time in hours; null while the patient is still admitted';
ALTER TABLE iceberg.silver.lab_results ALTER COLUMN is_abnormal COMMENT 'True when result_value is outside [reference_low, reference_high]';

COMMENT ON TABLE iceberg.gold.hospital_hourly_metrics IS 'Hospital wide figures per UTC hour for visits that occupy a bed (emergency, inpatient, ICU), recomputed from Silver up to GOLD_AS_OF. Read by Grafana and the website.';
ALTER TABLE iceberg.gold.hospital_hourly_metrics ALTER COLUMN current_patients COMMENT 'Patients admitted and not yet discharged at the end of the hour';
ALTER TABLE iceberg.gold.hospital_hourly_metrics ALTER COLUMN active_icu_patients COMMENT 'Patients in an ICU bed at the end of the hour';
ALTER TABLE iceberg.gold.hospital_hourly_metrics ALTER COLUMN abnormal_lab_results COMMENT 'Lab results outside the reference range measured in the hour';

COMMENT ON TABLE iceberg.gold.department_daily_metrics IS 'Per department and hospital calendar day (Asia/Ho_Chi_Minh): admissions, discharges, length of stay and bed use of visits that occupy a bed, and outpatient visits. Read by Grafana, the website and sql/trino/queries.sql.';
ALTER TABLE iceberg.gold.department_daily_metrics ALTER COLUMN unique_patients COMMENT 'Distinct patients that occupied a bed in the department that day';
ALTER TABLE iceberg.gold.department_daily_metrics ALTER COLUMN avg_length_of_stay_hours COMMENT 'Mean stay in hours of the visits discharged that day';
ALTER TABLE iceberg.gold.department_daily_metrics ALTER COLUMN stddev_length_of_stay_hours COMMENT 'Sample standard deviation of the stay of the visits discharged that day; null for fewer than two';
ALTER TABLE iceberg.gold.department_daily_metrics ALTER COLUMN bed_utilization COMMENT 'Occupied bed hours divided by capacity times 24. Capacity scales with the patients in Silver (GOLD_BEDS_PER_1000_PATIENTS)';
ALTER TABLE iceberg.gold.department_daily_metrics ALTER COLUMN outpatient_visits COMMENT 'Outpatient visits that day; they do not occupy a bed and are not admissions';

COMMENT ON TABLE iceberg.gold.lab_daily_metrics IS 'Lab tests and the share outside the reference range per test and hospital calendar day.';
ALTER TABLE iceberg.gold.lab_daily_metrics ALTER COLUMN abnormal_rate COMMENT 'abnormal_tests divided by total_tests';

COMMENT ON TABLE iceberg.gold.icu_occupancy IS 'ICU beds occupied and free per hour, against the configured ICU capacity.';
ALTER TABLE iceberg.gold.icu_occupancy ALTER COLUMN occupancy_rate COMMENT 'occupied_beds divided by total_beds';
