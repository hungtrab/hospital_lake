-- Trino views over Gold, stored in the Iceberg REST catalog.
-- Created by `make trino-views` (Compose) and `python -m scripts.k8s views`
-- (run after every `make gke-gold`).

-- Speed layer daily table, rewritten every hour by spark/batch/live_daily_gold.py
-- (same definition there). Created here as well so the view below can be
-- created before the first live run. It stays out of
-- sql/iceberg/create_gold_tables.sql, whose tables the batch benchmark resets.
CREATE TABLE IF NOT EXISTS iceberg.gold.live_department_daily_metrics (
    date date,
    department varchar,
    admissions bigint,
    discharges bigint
) WITH (partitioning = ARRAY['day(date)']);

-- Lambda serving view: batch Gold (spark/batch/silver_to_gold.py) is the
-- authority for every hospital day it has computed; live Gold
-- (spark/batch/live_daily_gold.py, hourly) fills the days after the last batch
-- day. Both count calendar days in Asia/Ho_Chi_Minh and only visits that occupy
-- a bed as admissions. Read by the website dashboard and sql/trino/queries.sql.
CREATE OR REPLACE VIEW iceberg.gold.department_daily_unified
COMMENT 'Admissions and discharges per department and hospital day: batch Gold up to its last day, live Gold after it (column source)'
AS
WITH batch_end AS (
    SELECT max(date) AS last_day FROM iceberg.gold.department_daily_metrics
)
SELECT date, department, admissions, discharges, 'batch' AS source
FROM iceberg.gold.department_daily_metrics
UNION ALL
SELECT live.date, live.department, live.admissions, live.discharges, 'live' AS source
FROM iceberg.gold.live_department_daily_metrics AS live
CROSS JOIN batch_end
WHERE batch_end.last_day IS NULL OR live.date > batch_end.last_day;
