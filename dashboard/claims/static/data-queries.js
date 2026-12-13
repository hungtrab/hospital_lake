// The ready-made queries of the data page and how values are written there (checked by dashboard/claims/data.test.mjs).
import {L, LOCALE} from './lang.js';

export const EXAMPLES = [
  [L('Stays per month', 'Số ca theo tháng'), 'trino', `SELECT month, sum(stays) AS stays, round(CAST(sum(stay_days) AS double) / sum(stays), 1) AS mean_days
FROM lakehouse.gold.stays_monthly
GROUP BY month ORDER BY month`],
  [L('Last batch day', 'Ngày batch cuối'), 'trino', `SELECT day, specialty, admissions, discharges, in_hospital
FROM lakehouse.gold.stays_daily
WHERE day = (SELECT max(day) FROM lakehouse.gold.stays_daily)
ORDER BY in_hospital DESC`],
  [L('Batch and stream in one query', 'Batch và stream trong một câu'), 'trino', `SELECT 'batch' AS source, max(day) AS newest_day, sum(admissions) AS admissions FROM lakehouse.gold.stays_daily
UNION ALL
SELECT 'stream', max(event_day), count_if(event_type = 'ADMISSION') FROM lakehouse.silver.stay_events`],
  [L('Why events were rejected', 'Vì sao sự kiện bị loại'), 'clickhouse', `SELECT arrayJoin(reasons) AS reason, count() AS events
FROM hospital.stay_events FINAL
WHERE outcome = 'REJECTED'
GROUP BY reason ORDER BY events DESC`],
  [L('Newest events', 'Sự kiện mới nhất'), 'clickhouse', `SELECT sent_at, event_type, event_day, stay_id, outcome
FROM hospital.stay_events FINAL
ORDER BY sent_at DESC LIMIT 20`],
  [L('Iceberg versions', 'Các phiên bản Iceberg'), 'trino', `SELECT committed_at, snapshot_id, operation
FROM lakehouse.silver."stay_events$snapshots"
ORDER BY committed_at DESC LIMIT 10`],
  [L('Stays with most events', 'Ca có nhiều sự kiện nhất'), 'mongodb', `[{"$group": {"_id": "$stay_id", "events": {"$sum": 1}}},
 {"$sort": {"events": -1}}, {"$limit": 10}]`]];

/** [engine, query] that shows the first rows of a table. */
export const look = table => table.layer === 'mongodb' ? ['mongodb', '[{"$limit": 20}]']
  : table.layer === 'clickhouse' ? ['clickhouse', `SELECT * FROM ${table.name} LIMIT 20`] : ['trino', `SELECT * FROM lakehouse.${table.name} LIMIT 20`];

export const size = bytes => {
  const step = Math.min(3, Math.max(1, Math.floor(Math.log(Math.max(bytes, 1)) / Math.log(1024))));
  return (bytes / 1024 ** step).toLocaleString(LOCALE, {maximumFractionDigits: step > 1 ? 1 : 0}) + ['', ' KB', ' MB', ' GB'][step];
};
export const cell = value => value == null ? '–' : typeof value === 'object' ? JSON.stringify(value) : String(value);
