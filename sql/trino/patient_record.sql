-- Every visit of one patient, from the batch history (silver.encounters) and
-- the live event ledger (silver.realtime_events), newest first. Used by the
-- website patient record. The API validates {patient_id} and sets {batch} and
-- {live} to TRUE or FALSE from its format, so Trino skips a source that cannot
-- hold it. A legacy (batch) code reads both: legacy patients are handed over to
-- the live hospital at T0 and can come back (generators/stream_generator/handover.py).
-- A legacy visit that is open in the export and continues live is 'handed_over'.
-- The stream part of silver.encounters (_source = 'stream', the nightly recompute)
-- holds the live visits again; they are read once, from the live ledger.
WITH live_events AS (
    SELECT encounter_id, event_id, event_type, event_time, department
    FROM iceberg.silver.realtime_events
    WHERE {live} AND patient_id = '{patient_id}' AND encounter_id IS NOT NULL
),
person AS (
    SELECT full_name, gender, birth_year
    FROM iceberg.silver.patients WHERE {batch} AND patient_id = '{patient_id}'
),
batch AS (
    SELECT 'batch' AS source, encounter_id, encounter_type, department,
           admission_time AS started, discharge_time AS ended,
           CASE WHEN discharge_time IS NOT NULL THEN 'discharged'
                WHEN encounter_id IN (SELECT encounter_id FROM live_events) THEN 'handed_over'
                ELSE 'open' END AS status
    FROM iceberg.silver.encounters WHERE {batch} AND patient_id = '{patient_id}' AND coalesce(_source, 'batch') = 'batch'
),
live AS (
    SELECT 'live' AS source, encounter_id,
           CASE WHEN count_if(event_type = 'ADMISSION') = 0 THEN 'outpatient'
                WHEN max_by(department, ROW(event_time, event_id)) FILTER (WHERE department IS NOT NULL) = 'ICU' THEN 'icu'
                WHEN max_by(department, ROW(event_time, event_id)) FILTER (WHERE department IS NOT NULL) = 'EMERGENCY' THEN 'emergency'
                ELSE 'inpatient' END AS encounter_type,
           max_by(department, ROW(event_time, event_id)) FILTER (WHERE department IS NOT NULL) AS department,
           min(event_time) AS started,
           max(event_time) FILTER (WHERE event_type IN ('DISCHARGE', 'OUTPATIENT_COMPLETED')) AS ended,
           CASE WHEN count_if(event_type = 'DISCHARGE') > 0 THEN 'discharged'
                WHEN count_if(event_type = 'ADMISSION') > 0 THEN 'inpatient'
                WHEN count_if(event_type = 'OUTPATIENT_COMPLETED') > 0 THEN 'completed'
                WHEN count_if(event_type = 'CONSULTATION_STARTED') > 0 THEN 'consulting'
                ELSE 'waiting' END AS status
    FROM live_events GROUP BY encounter_id
),
visits AS (
    SELECT * FROM batch UNION ALL SELECT * FROM live
)
SELECT v.source, v.encounter_id, v.encounter_type, v.department,
       to_iso8601(v.started), to_iso8601(v.ended), v.status,
       p.full_name, p.gender, p.birth_year
FROM visits v LEFT JOIN person p ON true
ORDER BY v.started DESC, v.encounter_id
LIMIT 200
