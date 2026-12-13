// The data-flow page as data: geometry of the diagram, the three scripts and their texts. Drawn by flow.js,
// checked by dashboard/claims/flow.test.mjs. A step is {on, e}; a branching step is {pre?, A, B, C?} of such parts.
// Edge keys are <from>_<to>.
import {day, nice, person} from './common.js';
import {L, LOCALE} from './lang.js';
import {EVENT, REASON, SPECIALTY} from './words.js';

export const COLORS = {src: '#2f6fb5', queue: '#6d4fc4', proc: '#c9591a', bronze: '#a0622d', silver: '#5f7183', gold: '#a3770a', bad: '#c0392b', serve: '#0e7c86', user: '#be3a7d'};
export const NODES = {
  gen: {x: 20, y: 60, w: 150, h: 90, kind: 'src', text: [L('Event sender', 'Bộ gửi'), L('8 per minute', '8 mỗi phút')]},
  kafka: {x: 210, y: 60, w: 160, h: 90, kind: 'queue', text: ['Kafka', L('event queue', 'hàng đợi')]},
  spark: {x: 430, y: 52, w: 410, h: 100, kind: 'proc', text: ['Spark Streaming', L('checks every event', 'kiểm tra từng sự kiện')]},
  bronze: {x: 430, y: 238, w: 160, h: 90, kind: 'bronze', text: ['Bronze', L('raw copy', 'bản gốc')]},
  silver: {x: 680, y: 238, w: 160, h: 90, kind: 'silver', text: ['Silver', L('clean data', 'dữ liệu sạch')]},
  gold: {x: 900, y: 238, w: 190, h: 90, kind: 'gold', text: ['Gold', L('ready counts', 'số đã đếm sẵn')]},
  ledger: {x: 30, y: 238, w: 150, h: 80, kind: 'bad', text: [L('Fault list', 'Sổ lỗi'), 'SQLite']},
  squar: {x: 222, y: 238, w: 155, h: 80, kind: 'bad', text: [L('Quarantine', 'Cách ly'), L('from stream', 'từ stream')]},
  quar: {x: 222, y: 400, w: 155, h: 80, kind: 'bad', text: [L('Quarantine', 'Cách ly'), L('from batch', 'từ batch')]},
  files: {x: 20, y: 600, w: 160, h: 80, kind: 'src', text: ['DATASUS', L('21 monthly files', '21 file tháng')]},
  ingest: {x: 415, y: 470, w: 125, h: 90, kind: 'proc', text: [L('Load', 'Nạp'), 'Spark']},
  b2s: {x: 560, y: 470, w: 160, h: 90, kind: 'proc', text: [L('Clean', 'Làm sạch'), 'Spark']},
  s2g: {x: 790, y: 470, w: 150, h: 90, kind: 'proc', text: [L('Count', 'Đếm'), 'Spark']},
  ml: {x: 970, y: 470, w: 140, h: 90, kind: 'proc', text: [L('Train model', 'Học mô hình'), 'Spark ML']},
  mongo: {x: 1150, y: 165, w: 130, h: 80, kind: 'serve', text: ['MongoDB', L('one stay', 'từng ca')]},
  ch: {x: 1150, y: 50, w: 130, h: 80, kind: 'serve', text: ['ClickHouse', L('live counts', 'số tức thời')]},
  trino: {x: 1150, y: 285, w: 130, h: 80, kind: 'serve', text: ['Trino', L('history', 'lịch sử')]},
  web: {x: 1330, y: 120, w: 130, h: 110, kind: 'user', text: ['Website', L('this page', 'trang này')]}};
export const EDGES = {
  gen_kafka: 'M170,105 L208,105', gen_ledger: 'M95,150 L95,236', kafka_spark: 'M370,105 L428,105',
  spark_bronze: 'M510,152 L510,236', spark_silver: 'M760,152 L760,236', spark_squar: 'M430,140 L400,140 L400,278 L379,278',
  spark_ch: 'M840,80 L1148,80', spark_mongo: 'M840,130 L1125,130 L1125,205 L1148,205',
  ch_web: 'M1280,90 L1305,90 L1305,150 L1328,150', mongo_web: 'M1280,205 L1328,205',
  gold_trino: 'M1090,300 L1115,300 L1115,325 L1148,325', trino_web: 'M1280,325 L1370,325 L1370,232',
  ml_web: 'M1110,515 L1420,515 L1420,232', ledger_web: 'M180,290 L200,290 L200,665 L1445,665 L1445,232',
  files_ingest: 'M180,640 L480,640 L480,562', ingest_bronze: 'M480,470 L480,330', bronze_b2s: 'M578,328 L578,468',
  b2s_silver: 'M700,470 L700,330', b2s_quar: 'M620,560 L620,600 L300,600 L300,482',
  silver_s2g: 'M815,328 L815,468', s2g_gold: 'M920,470 L920,330', silver_ml: 'M840,310 L868,310 L868,410 L1040,410 L1040,468'};
// [x, y, width, height, label x, label anchor, label]
export const LANES = {
  speed: [190, 26, 930, 154, 204, 'start', L('Speed layer', 'Luồng nhanh (speed layer)')],
  quar: [15, 205, 375, 370, 28, 'start', L('Bad data', 'Dữ liệu lỗi')],
  store: [410, 205, 710, 150, 424, 'start', L('Lakehouse (MinIO + Iceberg)', 'Kho dữ liệu (MinIO + Iceberg)')],
  batch: [410, 430, 710, 150, 1108, 'end', L('Batch layer', 'Luồng tính lại (batch layer)')],
  serve: [1135, 20, 160, 360, 1147, 'start', L('Serving', 'Trả lời (serving)')]};
export const SCRIPT = {
  speed: [
    {on: ['gen']},
    {on: ['kafka'], e: ['gen_kafka']},
    {on: ['spark'], e: ['kafka_spark']},
    {A: {on: ['bronze'], e: ['spark_bronze']}, B: {on: ['silver'], e: ['spark_silver']}, C: {on: ['squar'], e: ['spark_squar'], bad: true}},
    {A: {on: ['ch'], e: ['spark_ch']}, B: {on: ['mongo'], e: ['spark_mongo']}},
    {on: ['web'], e: ['ch_web', 'mongo_web']},
    {on: ['s2g', 'gold', 'trino', 'web'], e: ['silver_s2g', 's2g_gold', 'gold_trino', 'trino_web']}],
  batch: [
    {on: ['files']},
    {on: ['ingest', 'bronze'], e: ['files_ingest', 'ingest_bronze']},
    {pre: {on: ['b2s'], e: ['bronze_b2s']}, A: {on: ['silver'], e: ['b2s_silver']}, B: {on: ['quar'], e: ['b2s_quar'], bad: true}},
    {on: ['s2g', 'gold'], e: ['silver_s2g', 's2g_gold']},
    {on: ['trino', 'web'], e: ['gold_trino', 'trino_web']},
    {on: ['ml', 'web'], e: ['silver_ml', 'ml_web']}],
  bad: [
    {on: ['gen', 'ledger'], e: ['gen_ledger']},
    {on: ['kafka', 'spark'], e: ['gen_kafka', 'kafka_spark']},
    {A: {on: ['squar'], e: ['spark_squar'], bad: true}, B: {on: ['bronze'], e: ['spark_bronze']}, C: {on: ['ch'], e: ['spark_ch']}},
    {on: ['web'], e: ['ch_web', 'ledger_web']}]};

const time = text => {
  const at = new Date(text.replace(' ', 'T').replace(/Z?$/, 'Z'));
  return at.toLocaleTimeString(LOCALE, {hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false, timeZone: 'Asia/Ho_Chi_Minh'});
};
const number = value => Math.round(value).toLocaleString(LOCALE);

/** The texts of a script. `live` is the answer of /api/live; the example is the newest real event in it. */
export function texts(mode, live) {
  if (mode === 'batch') return BATCH;
  const broken = r => r.outcome === 'REJECTED' && (!r.stay_id || r.stay_id.includes('-fault'));
  const row = live?.latest.find(r => mode === 'bad' ? broken(r) : r.outcome === 'ACCEPTED') || null;
  return (mode === 'bad' ? bad : speed)(row, live);
}

function speed(r, live) {
  const kind = r ? EVENT[r.event_type] : '', none = L('waiting for an event', 'đang chờ sự kiện');
  const total = live ? Object.values(live.totals).reduce((a, b) => a + b, 0) : 0, place = r && `partition ${r.partition}, offset ${r.offset}`;
  return [
    {t: L('A real stay becomes an event', 'Ca thật thành một sự kiện'),
      inp: r ? `${kind}, ${day(r.event_day)}\n${person(r)}, ${SPECIALTY[r.specialty] || ''}\n${nice(r.hospital_name)}` : none,
      out: r ? `{ "event_id": "${r.stay_id}-${r.event_type.toLowerCase()}",\n  "event_type": "${r.event_type}",\n  "event_time": "${r.event_day}T00:00:00Z",\n  "payload": { "stay_id": "${r.stay_id}",\n               "DIAG_PRINC": "${r.diagnosis}", … } }` : none, writes: ''},
    {t: L('Kafka keeps it in a queue for 7 days', 'Kafka giữ trong hàng đợi 7 ngày'), inp: L('JSON event', 'sự kiện JSON'), out: r ? place : none, writes: 'hospital.stays'},
    {t: L('Spark checks it', 'Spark kiểm tra'), inp: r ? place : none,
      out: r ? L(`${r.stay_id}: valid\n(or late, duplicate, rejected)`, `${r.stay_id}: hợp lệ\n(hoặc trễ, trùng, bị loại)`) : none, writes: ''},
    {t: L('Spark writes Bronze and Silver', 'Spark ghi Bronze và Silver'), inp: L('checked events', 'các sự kiện đã kiểm tra'),
      A: {t: L('Bronze: exact copy', 'Bronze: chép nguyên văn'), out: r ? `${place}\nJSON` : none, writes: 'bronze.stay_events_raw'},
      B: {t: L('Silver: clean', 'Silver: đã làm sạch'), out: r ? `${r.stay_id}, ${kind.toLowerCase()} ${day(r.event_day)}\n${person(r)}, ${r.diagnosis}` : none, writes: 'silver.stay_events'},
      C: {t: L('Quarantine: rejected only', 'Cách ly: chỉ tin bị loại'), out: L('not this one, it is valid', 'không có tin này, vì nó hợp lệ'), writes: 'silver.stay_events_rejected'}},
    {t: L('Spark fills the fast stores', 'Spark ghi vào kho trả lời nhanh'), inp: L('checked events', 'các sự kiện đã kiểm tra'),
      A: {t: L('ClickHouse: counts', 'ClickHouse: để đếm'), out: live ? L(`${number(total)} events`, `${number(total)} sự kiện`) : none, writes: 'hospital.stay_events'},
      B: {t: L('MongoDB: one stay', 'MongoDB: từng ca'), out: r ? r.stay_id : none, writes: 'stay_events'}},
    {t: live?.delay_seconds ? L(`On the website after about ${number(live.delay_seconds)} s`, `Lên website sau khoảng ${number(live.delay_seconds)} giây`) : L('On the website', 'Lên website'),
      inp: 'ClickHouse, MongoDB', out: r ? `${time(r.sent_at)} ${kind}\n${person(r)}\n${nice(r.hospital_name)}` : none, writes: ''},
    {t: L('Gold (from batch) + live changes = in hospital now', 'Gold (từ batch) + thay đổi trực tiếp = đang nằm viện'),
      inp: L('Gold: in hospital on the last batch day\nClickHouse: admitted and discharged since', 'Gold: số người nằm viện ngày batch cuối\nClickHouse: nhập và ra từ đó'), out: L('In hospital now (Overview)', 'Đang nằm viện (Tổng quan)'), writes: ''}];
}

const BATCH = [
  {t: L('Public hospital records', 'Hồ sơ bệnh viện đã công bố'), inp: 'DATASUS, Brazil', out: L('21 monthly files\n5,200,350 records', '21 file tháng\n5.200.350 hồ sơ'), writes: ''},
  {t: L('Source to Bronze: exact copy', 'Nguồn → Bronze: chép nguyên văn'), inp: L('21 files', '21 file'), out: L('5,200,350 rows, all text', '5.200.350 dòng, toàn bộ là chữ'), writes: 'bronze.claims_raw'},
  {t: L('Bronze to Silver: clean', 'Bronze → Silver: làm sạch'), inp: 'bronze.claims_raw',
    A: {t: L('Silver: usable stays', 'Silver: ca dùng được'), out: L('3.7 million stays\n(the newest days stay with the stream)', '3,7 triệu ca\n(những ngày mới nhất để cho stream)'), writes: 'silver.stays'},
    B: {t: L('Quarantine: with reason', 'Cách ly: kèm lý do'), out: L('92,819 continue a long stay\n53 wrong sex code\n15 impossible age', '92.819 nối tiếp ca nằm dài\n53 giới tính sai\n15 tuổi vô lý'), writes: 'silver.stays_rejected'}},
  {t: L('Silver to Gold: count', 'Silver → Gold: đếm sẵn'), inp: 'silver.stays', out: L('per day, month, disease,\nprocedure and hospital (636)', 'theo ngày, tháng, bệnh,\nthủ thuật và bệnh viện (636)'), writes: 'gold.stays_daily, gold.stays_monthly, …'},
  {t: L('Trino reads Gold for the website', 'Trino đọc Gold cho website'), inp: 'SQL', out: L('History page', 'trang Lịch sử'), writes: ''},
  {t: L('Silver trains the model', 'Silver dạy mô hình'), inp: L('501,052 stays of 2025', '501.052 ca năm 2025'), out: L('AUC 0.866 on 499,986 stays of 2026', 'AUC 0,866 trên 499.986 ca năm 2026'), writes: 'MinIO'}];

function bad(r) {
  const reason = r ? r.reasons.map(code => REASON[code] || code).join(', ') : '', none = L('waiting for a fault', 'đang chờ ca lỗi');
  const name = r ? r.stay_id || L('unreadable message', 'tin không đọc được') : none, place = r && `partition ${r.partition}, offset ${r.offset}`;
  return [
    {t: L('A copy is broken on purpose and noted', 'Cố ý làm hỏng một bản sao và ghi sổ'), inp: L('a real event', 'một sự kiện thật'), out: r ? `${name}\n${reason}` : none, writes: 'SQLite'},
    {t: L('Spark finds it without being told', 'Spark tự tìm ra, không được báo trước'), inp: r ? place : none, out: r ? L(`rejected: ${reason}`, `bị loại: ${reason}`) : none, writes: ''},
    {t: L('It is kept, not deleted', 'Giữ lại, không xoá'), inp: L('rejected event', 'tin bị loại'),
      A: {t: L('Quarantine: with reason', 'Cách ly: kèm lý do'), out: r ? `${name}\n${reason}` : none, writes: 'silver.stay_events_rejected'},
      B: {t: L('Bronze: exact copy', 'Bronze: nguyên văn'), out: r ? place : none, writes: 'bronze.stay_events_raw'},
      C: {t: L('ClickHouse: the verdict', 'ClickHouse: kết luận'), out: r ? 'REJECTED' : none, writes: 'hospital.stay_events'}},
    {t: L('Fault list and verdict are compared', 'So sổ lỗi với kết luận'), inp: 'SQLite\nClickHouse', out: L('Caught or missed (Bad data)', 'Đã bắt hoặc lọt (Dữ liệu lỗi)'), writes: ''}];
}

const published = row => Object.entries(row).map(([name, value]) => `${name} = ${value}`).join('\n');
const cleaned = r => [[L('ward type', 'chuyên khoa'), SPECIALTY[r.specialty] || r.specialty], [L('patient', 'người bệnh'), person(r)], [L('admitted', 'nhập viện'), day(r.admitted_on)],
  r.discharged_on && [L('discharged', 'ra viện'), L(`${day(r.discharged_on)}, ${r.stay_days} days`, `${day(r.discharged_on)}, nằm ${r.stay_days} ngày`)], [L('disease', 'bệnh'), r.diagnosis],
  r.died != null && [L('died', 'tử vong'), r.died ? L('yes', 'có') : L('no', 'không')]].filter(Boolean).map(([name, value]) => `${name}: ${value}`).join('\n');

/** Where Bronze, Silver and Gold come from: [{layer, t, from, out, writes}]. trace is the answer of /api/trace. */
export function origins(mode, trace) {
  const batch = trace?.batch, stream = trace?.stream, gold = batch?.gold, wait = L('loading', 'đang tải');
  const from = {bronze: L('copied from ', 'chép từ '), silver: L('cleaned from ', 'làm sạch từ '), gold: L('counted from ', 'đếm từ ')};
  const counts = gold && [[`${SPECIALTY[gold.specialty]}, ${day(gold.day)}`], [L('discharged', 'ra viện'), gold.discharges], [L('admitted', 'nhập viện'), gold.admissions], [L('died', 'tử vong'), gold.deaths],
    [L('in hospital', 'đang nằm'), gold.in_hospital]].map(([name, value]) => value == null ? name : `${name}: ${number(value)}`).join('\n');
  if (mode === 'batch') return [
    {layer: 'bronze', t: 'Bronze', from: from.bronze + 'DATASUS', out: batch ? published(batch.bronze) : wait, writes: 'bronze.claims_raw'},
    {layer: 'silver', t: 'Silver', from: from.silver + 'Bronze', out: batch ? cleaned(batch.silver) : wait, writes: 'silver.stays'},
    {layer: 'gold', t: 'Gold', from: from.gold + 'Silver', out: counts || wait, writes: 'gold.stays_daily'}];
  return [
    {layer: 'bronze', t: 'Bronze', from: from.bronze + 'Kafka', out: stream ? published(stream.bronze) : wait, writes: 'bronze.stay_events_raw'},
    {layer: 'silver', t: 'Silver', from: from.silver + L('the same events', 'chính các sự kiện đó'), out: stream ? cleaned(stream.silver) : wait, writes: 'silver.stay_events'},
    {layer: 'gold', t: 'Gold', from: from.gold + L('the batch Silver, not by the stream', 'Silver của batch, không phải stream'), out: counts || wait, writes: 'gold.stays_daily'}];
}
