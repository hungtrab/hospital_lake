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

/** The store a query runs on, read from the query itself: a JSON pipeline goes to MongoDB, the hospital database to ClickHouse,
 * everything else (the lakehouse catalog) to Trino. There is no store to pick, so a query cannot be sent to the wrong one. */
export const engineOf = text => /^\s*[[{]/.test(text) ? 'mongodb' : /\bhospital\./i.test(text) ? 'clickhouse' : 'trino';
export const ENGINE = {trino: 'Trino', clickhouse: 'ClickHouse', mongodb: 'MongoDB'};

/** What each table holds, in a few words. Keys are table names; the two fast stores are keyed by their layer. */
export const ABOUT = {
  'bronze.claims_raw': L('Past stay records, as downloaded', 'Hồ sơ nằm viện cũ, nguyên như tải về'),
  'bronze.stay_events_raw': L('Live events, as received', 'Sự kiện trực tiếp, nguyên như nhận được'),
  'silver.stays': L('Past stays that passed the checks', 'Ca nằm viện cũ đã qua kiểm tra'),
  'silver.stays_rejected': L('Past records that failed, with the reason', 'Hồ sơ cũ bị loại, kèm lý do'),
  'silver.stay_events': L('Valid live events, no duplicates', 'Sự kiện trực tiếp hợp lệ, không trùng'),
  'silver.stay_events_rejected': L('Live events that failed, with the reason', 'Sự kiện trực tiếp bị loại, kèm lý do'),
  'gold.stays_daily': L('Admitted, discharged, in hospital per day', 'Nhập viện, ra viện, đang nằm viện mỗi ngày'),
  'gold.stays_monthly': L('Stays and days per month and ward type', 'Số ca và ngày nằm theo tháng, chuyên khoa'),
  'gold.stays_by_diagnosis': L('Stays per disease group, age and sex', 'Số ca theo nhóm bệnh, tuổi, giới'),
  'gold.stays_by_procedure': L('Stays per procedure', 'Số ca theo thủ thuật'),
  'gold.stays_by_hospital': L('Stays per hospital', 'Số ca theo bệnh viện'),
  'gold.claims_quality': L('Errors found in each source file', 'Lỗi tìm thấy trong từng file nguồn'),
  'gold.code_names': L('Names of disease and procedure codes', 'Tên của mã bệnh và mã thủ thuật'),
  clickhouse: L('Every live event, for live counts', 'Mọi sự kiện trực tiếp, để đếm nhanh'),
  mongodb: L('Live events by stay, for the stay page', 'Sự kiện trực tiếp theo từng ca, để tra một ca')};
export const about = table => ABOUT[table.layer] || ABOUT[table.name] || '';

/** [engine, query] that shows the first rows of a table. */
export const look = table => table.layer === 'mongodb' ? ['mongodb', '[{"$limit": 20}]']
  : table.layer === 'clickhouse' ? ['clickhouse', `SELECT * FROM ${table.name} LIMIT 20`] : ['trino', `SELECT * FROM lakehouse.${table.name} LIMIT 20`];

export const size = bytes => {
  const step = Math.min(3, Math.max(1, Math.floor(Math.log(Math.max(bytes, 1)) / Math.log(1024))));
  return (bytes / 1024 ** step).toLocaleString(LOCALE, {maximumFractionDigits: step > 1 ? 1 : 0}) + ['', ' KB', ' MB', ' GB'][step];
};
export const cell = value => value == null ? '–' : typeof value === 'object' ? JSON.stringify(value) : String(value);
