// The data-flow page as data: geometry of the diagram, the three scripts and their texts. Drawn by flow.js,
// checked by dashboard/claims/flow.test.mjs. A step is {on, e}; a branching step is {pre?, A, B, C?} of such parts.
// Edge keys are <from>_<to>.
import {day, nice} from './common.js';
import {EVENT, REASON, SEX, SPECIALTY} from './words.js';

export const COLORS = {src: '#2f6fb5', queue: '#6d4fc4', proc: '#c9591a', bronze: '#a0622d', silver: '#5f7183', gold: '#a3770a', bad: '#c0392b', serve: '#0e7c86', user: '#be3a7d'};
export const NODES = {
  gen: {x: 20, y: 60, w: 150, h: 90, kind: 'src', text: ['Phát lại ca thật', 'bộ gửi sự kiện', '8 sự kiện mỗi phút']},
  kafka: {x: 210, y: 60, w: 160, h: 90, kind: 'queue', text: ['Hàng đợi sự kiện', 'Kafka', 'giữ 7 ngày']},
  spark: {x: 430, y: 52, w: 410, h: 100, kind: 'proc', text: ['Kiểm tra liên tục', 'Spark Structured Streaming', 'gom tin mới sau mỗi lượt']},
  bronze: {x: 430, y: 238, w: 160, h: 90, kind: 'bronze', text: ['Kho bản gốc', 'Bronze', 'nguyên văn từ nguồn']},
  silver: {x: 680, y: 238, w: 160, h: 90, kind: 'silver', text: ['Kho đã làm sạch', 'Silver', 'Spark kiểm tra rồi ghi']},
  gold: {x: 900, y: 238, w: 190, h: 90, kind: 'gold', text: ['Kho số liệu tổng hợp', 'Gold', 'batch đếm từ Silver']},
  ledger: {x: 30, y: 238, w: 150, h: 80, kind: 'bad', text: ['Sổ lỗi đã gửi', 'SQLite', 'ghi từng ca cố ý']},
  squar: {x: 222, y: 238, w: 155, h: 80, kind: 'bad', text: ['Cách ly (stream)', 'Silver', 'kèm lý do']},
  quar: {x: 222, y: 400, w: 155, h: 80, kind: 'bad', text: ['Cách ly (batch)', 'Silver', 'kèm lý do']},
  files: {x: 20, y: 600, w: 160, h: 80, kind: 'src', text: ['Hồ sơ đã công bố', 'DATASUS, Brazil', '21 file tháng']},
  ingest: {x: 415, y: 470, w: 125, h: 90, kind: 'proc', text: ['Tải và nạp', 'Spark', '29 cột cần dùng']},
  b2s: {x: 560, y: 470, w: 160, h: 90, kind: 'proc', text: ['Làm sạch', 'Spark', 'cùng bộ quy tắc']},
  s2g: {x: 790, y: 470, w: 150, h: 90, kind: 'proc', text: ['Tổng hợp', 'Spark', 'đếm sẵn']},
  ml: {x: 970, y: 470, w: 140, h: 90, kind: 'proc', text: ['Học mô hình', 'Spark ML (MLP)', 'nằm quá 3 ngày?']},
  mongo: {x: 1150, y: 165, w: 130, h: 80, kind: 'serve', text: ['Từng ca', 'MongoDB', 'tra theo mã ca']},
  ch: {x: 1150, y: 50, w: 130, h: 80, kind: 'serve', text: ['Số tức thời', 'ClickHouse', 'kết luận từng tin']},
  trino: {x: 1150, y: 285, w: 130, h: 80, kind: 'serve', text: ['Lịch sử', 'Trino (SQL)', 'đọc kho Gold']},
  web: {x: 1330, y: 120, w: 130, h: 110, kind: 'user', text: ['Website', 'HospitalLake', 'trang này']}};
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
  speed: [190, 26, 930, 154, 204, 'start', 'Luồng nhanh (speed layer)'],
  quar: [15, 205, 375, 370, 28, 'start', 'Dữ liệu lỗi'],
  store: [410, 205, 710, 150, 424, 'start', 'Kho dữ liệu (MinIO + Iceberg)'],
  batch: [410, 430, 710, 150, 1108, 'end', 'Luồng tính lại (batch layer)'],
  serve: [1135, 20, 160, 360, 1147, 'start', 'Trả lời (serving)']};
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
  return at.toLocaleTimeString('vi-VN', {hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false, timeZone: 'Asia/Ho_Chi_Minh'});
};
const number = value => Math.round(value).toLocaleString('vi-VN');
const person = r => [SEX[r.sex], r.age != null && `${r.age} tuổi`].filter(Boolean).join(', ');

/** The texts of a script. `live` is the answer of /api/live; the example is the newest real event in it. */
export function texts(mode, live) {
  if (mode === 'batch') return BATCH;
  const broken = r => r.outcome === 'REJECTED' && (!r.stay_id || r.stay_id.includes('-fault'));
  const row = live?.latest.find(r => mode === 'bad' ? broken(r) : r.outcome === 'ACCEPTED') || null;
  return (mode === 'bad' ? bad : speed)(row, live);
}

function speed(r, live) {
  const sent = r ? time(r.sent_at) : '', kind = r ? EVENT[r.event_type] : '', none = 'đang chờ sự kiện đầu tiên';
  const total = live ? Object.values(live.totals).reduce((a, b) => a + b, 0) : 0;
  return [
    {t: 'Gửi một sự kiện', wait: '8 sự kiện mỗi phút',
      what: 'Một ca nhập viện hoặc ra viện thật được phát lại thành tin JSON.',
      inp: r ? `${kind} ngày ${day(r.event_day)}\n${person(r)}, ${SPECIALTY[r.specialty] || ''}\n${nice(r.hospital_name)}` : none,
      out: r ? `{ "event_id": "${r.stay_id}-${r.event_type.toLowerCase()}",\n  "event_type": "${r.event_type}",\n  "event_time": "${r.event_day}T00:00:00Z",\n  "payload": { "stay_id": "${r.stay_id}",\n               "DIAG_PRINC": "${r.diagnosis}", … } }` : none, writes: ''},
    {t: 'Kafka nhận và xếp hàng', wait: sent && `lúc ${sent}`,
      what: 'Kafka giữ tin 7 ngày. Nếu Spark dừng, tin vẫn chờ ở đây.',
      inp: 'tin JSON', out: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}` : none, writes: 'hospital.stays'},
    {t: 'Spark kiểm tra', wait: 'mỗi lượt 6 đến 10 giây',
      what: 'Mỗi tin nhận một kết luận: hợp lệ, trùng, trễ hoặc bị loại.',
      inp: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}` : none, out: r ? `${r.stay_id}: HỢP LỆ` : none, writes: ''},
    {t: 'Ghi Bronze, Silver', wait: '2 đến 3 giây', inp: 'các tin vừa kiểm tra',
      A: {t: 'Bronze', what: 'chép nguyên văn mọi tin.', out: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}\nnguyên văn tin JSON` : none, writes: 'bronze.stay_events_raw'},
      B: {t: 'Silver', what: 'tin hợp lệ, đã đổi sang đúng kiểu, bỏ tin trùng.', out: r ? `${r.stay_id}, ${kind.toLowerCase()} ${day(r.event_day)}\n${person(r)}, bệnh ${r.diagnosis}` : none, writes: 'silver.stay_events'},
      C: {t: 'Cách ly', what: 'tin bị loại, kèm lý do.', out: 'tin này hợp lệ, không vào đây', writes: 'silver.stay_events_rejected'}},
    {t: 'Đưa sang kho trả lời nhanh', wait: 'cùng lượt', inp: 'các tin vừa kiểm tra',
      A: {t: 'ClickHouse', what: 'đếm thật nhanh.', out: live ? `${number(total)} tin đã nhận` : none, writes: 'hospital.stay_events'},
      B: {t: 'MongoDB', what: 'tra từng ca theo mã.', out: r ? r.stay_id : none, writes: 'stay_events'}},
    {t: 'Hiện lên website', wait: live?.delay_seconds ? `khoảng ${number(live.delay_seconds)} giây từ lúc gửi` : '',
      what: 'Trang Trực tiếp hỏi lại mỗi 3 giây.',
      inp: 'ClickHouse, MongoDB', out: r ? `${sent} ${kind}\n${person(r)}\n${nice(r.hospital_name)}` : none, writes: ''},
    {t: 'Cộng với Gold', wait: '',
      what: 'Gold do luồng batch đếm từ Silver. Website lấy số người nằm viện trong Gold, rồi cộng ca nhập và trừ ca ra của stream.',
      inp: 'Gold: đến hết 31/03\nClickHouse: từ 01/04', out: 'số người đang nằm viện\n(trang Tổng quan)', writes: ''}];
}

const BATCH = [
  {t: 'Hồ sơ nội trú đã công bố', wait: '21 tháng', what: 'Bộ Y tế Brazil (DATASUS) công bố mỗi tháng một file.',
    inp: 'bệnh viện gửi hồ sơ', out: '21 file, 5.200.350 hồ sơ', writes: ''},
  {t: 'Nguồn → Bronze', wait: 'vài phút', what: 'Spark chép nguyên văn 29 cột cần dùng, bỏ các cột riêng tư.',
    inp: '21 file tháng', out: '5.200.350 dòng', writes: 'bronze.claims_raw'},
  {t: 'Bronze → Silver', wait: '', inp: 'bronze.claims_raw\n5.200.350 dòng',
    A: {t: 'Silver', what: 'đổi mã thành tên, chữ thành ngày và số. Ca từ 01/04 để dành cho stream.', out: '3.709.227 ca', writes: 'silver.stays'},
    B: {t: 'Cách ly', what: 'dòng không dùng được, kèm lý do.', out: '92.819 hồ sơ nối tiếp của ca nằm dài\n53 giới tính sai, 15 tuổi vô lý', writes: 'silver.stays_rejected'}},
  {t: 'Silver → Gold', wait: '', what: 'Spark gom các ca rồi đếm sẵn theo ngày, tháng, bệnh, thủ thuật và bệnh viện.',
    inp: 'silver.stays\n3.709.227 ca', out: 'số ca, ngày nằm, tử vong, ICU\ncủa 636 bệnh viện', writes: 'gold.stays_daily, gold.stays_monthly, …'},
  {t: 'Hỏi lịch sử', wait: 'vài giây', what: 'Trino đọc Gold bằng SQL và trả lời website.',
    inp: 'mỗi tháng có bao nhiêu ca?', out: 'trang Lịch sử', writes: ''},
  {t: 'Học mô hình dự đoán', wait: 'khoảng 8 phút', what: 'Mạng nơ-ron học từ Silver, chỉ dùng điều biết lúc nhập viện.',
    inp: 'học 501.052 ca năm 2025\nkiểm tra 499.986 ca năm 2026', out: 'AUC 0,866\n(đoán theo khoa: 0,701)', writes: 'file mô hình trên MinIO'}];

function bad(r) {
  const reason = r ? r.reasons.map(code => REASON[code] || code).join(', ') : '', none = 'đang chờ ca lỗi đầu tiên';
  const name = r ? r.stay_id || 'tin không đọc được mã ca' : none, sent = r ? time(r.sent_at) : '';
  return [
    {t: 'Cố ý gửi một tin lỗi', wait: sent && `lúc ${sent}`, what: 'Chép một sự kiện thật, làm hỏng bản chép và ghi vào sổ. Có 9 loại lỗi.',
      inp: 'một sự kiện thật', out: r ? `${name}\n${reason}` : none, writes: 'sổ lỗi đã gửi'},
    {t: 'Spark tự tìm ra lỗi', wait: 'mỗi lượt 6 đến 10 giây', what: 'Spark không được báo trước. Tin lỗi không làm dừng luồng.',
      inp: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}` : none, out: r ? `BỊ LOẠI: ${reason}` : none, writes: ''},
    {t: 'Giữ lại, không xoá', wait: '2 đến 3 giây', inp: 'tin bị loại',
      A: {t: 'Cách ly', what: 'tin lỗi kèm lý do.', out: r ? `${name}\n${reason}` : none, writes: 'silver.stay_events_rejected'},
      B: {t: 'Bronze', what: 'bản gốc để xử lý lại khi cần.', out: 'nguyên văn tin đã nhận', writes: 'bronze.stay_events_raw'},
      C: {t: 'ClickHouse', what: 'kết luận để website đọc.', out: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}\nbị loại` : none, writes: 'hospital.stay_events'}},
    {t: 'So với sổ', wait: '', what: 'Khớp là "Đã bắt". Không khớp, hoặc quá 2 phút chưa thấy, là "Lọt".',
      inp: 'sổ lỗi đã gửi\nkết luận của Spark', out: 'trang Dữ liệu lỗi', writes: ''}];
}

const published = row => Object.entries(row).map(([name, value]) => `${name} = ${value}`).join('\n');
const cleaned = r => [`chuyên khoa: ${SPECIALTY[r.specialty] || r.specialty}`, `người bệnh: ${person(r)}`, `nhập viện: ${day(r.admitted_on)}`,
  r.discharged_on && `ra viện: ${day(r.discharged_on)}, nằm ${r.stay_days} ngày`, `bệnh: ${r.diagnosis}`, r.died != null && (r.died ? 'tử vong' : 'còn sống')].filter(Boolean).join('\n');

/** Where Bronze, Silver and Gold come from: [{layer, t, from, what, out, writes}]. trace is the answer of /api/trace. */
export function origins(mode, trace) {
  const batch = trace?.batch, stream = trace?.stream, gold = batch?.gold, wait = 'đang tải…';
  const ward = gold && `${SPECIALTY[gold.specialty]}, ngày ${day(gold.day)}`;
  if (mode === 'batch') return [
    {layer: 'bronze', t: 'Bronze', from: '21 file của DATASUS', what: 'Chép nguyên văn', out: batch ? published(batch.bronze) : wait, writes: 'bronze.claims_raw'},
    {layer: 'silver', t: 'Silver', from: 'Bronze', what: 'Đổi mã thành tên, tách dòng lỗi', out: batch ? cleaned(batch.silver) : wait, writes: 'silver.stays'},
    {layer: 'gold', t: 'Gold', from: 'Silver', what: 'Gom các ca cùng ngày, cùng khoa rồi đếm',
      out: gold ? `${ward}\nra viện: ${number(gold.discharges)}\nnhập viện: ${number(gold.admissions)}\ntử vong: ${number(gold.deaths)}\nđang nằm: ${number(gold.in_hospital)}` : wait, writes: 'gold.stays_daily'}];
  return [
    {layer: 'bronze', t: 'Bronze', from: 'Kafka', what: 'Chép nguyên văn mọi tin', out: stream ? published(stream.bronze) : wait, writes: 'bronze.stay_events_raw'},
    {layer: 'silver', t: 'Silver', from: 'các tin Spark vừa kiểm tra', what: 'Đổi mã thành tên, bỏ tin trùng và tin lỗi', out: stream ? cleaned(stream.silver) : wait, writes: 'silver.stay_events'},
    {layer: 'gold', t: 'Gold', from: 'Silver của luồng batch', what: 'Batch đếm sẵn, stream không ghi Gold',
      out: gold ? `${ward}\nđang nằm: ${number(gold.in_hospital)}` : wait, writes: 'gold.stays_daily'}];
}
