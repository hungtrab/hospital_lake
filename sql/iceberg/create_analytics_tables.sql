-- Gold tables written by spark/analytics/advanced_gold.py (full recompute each run).
-- Note: the job splits this file on semicolons, so comments must not contain one.

-- Admissions per department by local hour of day (pivot of silver.encounters).
CREATE TABLE IF NOT EXISTS iceberg.gold.department_hourly_admissions (
    department STRING,
    h00 BIGINT, h01 BIGINT, h02 BIGINT, h03 BIGINT, h04 BIGINT, h05 BIGINT,
    h06 BIGINT, h07 BIGINT, h08 BIGINT, h09 BIGINT, h10 BIGINT, h11 BIGINT,
    h12 BIGINT, h13 BIGINT, h14 BIGINT, h15 BIGINT, h16 BIGINT, h17 BIGINT,
    h18 BIGINT, h19 BIGINT, h20 BIGINT, h21 BIGINT, h22 BIGINT, h23 BIGINT,
    total BIGINT,
    computed_at TIMESTAMP_LTZ
) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Length-of-stay percentiles per department: exact values from a pandas UDAF,
-- percentile_approx kept beside them as a cross-check.
CREATE TABLE IF NOT EXISTS iceberg.gold.department_los_percentiles (
    department STRING,
    discharged_encounters BIGINT,
    mean_los_hours DOUBLE,
    p50_los_hours DOUBLE,
    p90_los_hours DOUBLE,
    p90_los_hours_approx DOUBLE,
    computed_at TIMESTAMP_LTZ
) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');
