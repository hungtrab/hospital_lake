// The data-flow page as data: geometry of the diagram, the three scripts and their texts. Drawn by flow.js,
// checked by dashboard/claims/flow.test.mjs. A step is {on, e}; a branching step is {pre?, A, B, C?} of such parts.
// Edge keys are <from>_<to>.
import {day} from './common.js';
import {EVENT, REASON, SEX, SPECIALTY} from './words.js';

export const COLORS = {src: '#2f6fb5', queue: '#6d4fc4', proc: '#c9591a', bronze: '#a0622d', silver: '#5f7183', gold: '#a3770a', bad: '#c0392b', serve: '#0e7c86', user: '#be3a7d'};
export const KINDS = {src: 'Nguồn dữ liệu', queue: 'Hàng đợi', proc: 'Xử lý (Spark)', bronze: 'Bản gốc', silver: 'Đã làm sạch', gold: 'Tổng hợp', bad: 'Cách ly, sổ lỗi', serve: 'Trả lời', user: 'Người xem'};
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
  speed: [190, 26, 930, 154, 204, 'start', 'LUỒNG NHANH (speed layer): dữ liệu mới, xử lý trong vài giây'],
  quar: [15, 205, 375, 370, 28, 'start', 'DỮ LIỆU LỖI: giữ lại, không xoá'],
  store: [410, 205, 710, 150, 424, 'start', 'KHO DỮ LIỆU (lakehouse): MinIO lưu file, Iceberg quản lý bảng'],
  batch: [410, 430, 710, 150, 1108, 'end', 'LUỒNG TÍNH LẠI (batch layer): đọc cả kho, tính đầy đủ'],
  serve: [1135, 20, 160, 360, 1147, 'start', 'TRẢ LỜI (serving)']};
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
  const sent = r ? time(r.sent_at) : '', done = r ? time(r.processed_at) : '', kind = r ? EVENT[r.event_type] : '';
  const total = live ? Object.values(live.totals).reduce((a, b) => a + b, 0) : 0;
  const none = 'đang chờ sự kiện đầu tiên';
  return [
    {t: 'Phát lại một ca thật', wait: 'cách đều 7,5 giây một sự kiện', clock: sent,
      what: 'Bộ gửi đọc các ca nhập viện, ra viện thật từ ngày 01/04/2026, theo đúng thứ tự ngày, và đóng mỗi việc thành một tin JSON. Nguồn chỉ có ngày, không có giờ, nên chỉ nhịp gửi là do nhóm đặt.',
      inp: r ? `${kind} ngày ${day(r.event_day)}\n${person(r)}, ${SPECIALTY[r.specialty] || ''}\n${r.hospital_name}` : none,
      out: r ? `{ "event_id": "${r.stay_id}-${r.event_type.toLowerCase()}",\n  "event_type": "${r.event_type}",\n  "event_time": "${r.event_day}T00:00:00Z",\n  "source": "sih-replay", "version": 1,\n  "payload": { "stay_id": "${r.stay_id}",\n               "DIAG_PRINC": "${r.diagnosis}", … } }` : none,
      writes: 'chưa lưu ở đâu', next: 'gửi tin vào hàng đợi Kafka.'},
    {t: 'Kafka nhận và xếp hàng', wait: 'gần như tức thì', clock: sent,
      what: 'Kafka như một băng chuyền: nhận tin, gắn số thứ tự và giữ 7 ngày. Nếu Spark dừng, tin vẫn nằm đây chờ để đọc tiếp.',
      inp: 'tin JSON ở bước 1', out: r ? `băng chuyền hospital.stays\nngăn ${r.partition}, số thứ tự ${r.offset}\n(nội dung giữ nguyên)` : none,
      writes: 'topic hospital.stays', next: 'Spark lấy tin ở lượt kế tiếp.'},
    {t: 'Spark kiểm tra từng tin', wait: 'mỗi lượt khoảng 6 đến 10 giây', clock: '',
      what: 'Spark lấy mọi tin mới, đổi chữ thành đúng kiểu dữ liệu, tra mã, rồi cho mỗi tin đúng một kết luận: hợp lệ, trùng, đến trễ hoặc bị loại kèm lý do. Bộ quy tắc này dùng chung với luồng batch.',
      inp: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}` : none, out: r ? `${r.stay_id}\nbệnh ${r.diagnosis} (${r.diagnosis_name})\nkhông trùng, không trễ → HỢP LỆ` : none,
      writes: 'điểm đánh dấu đã đọc tới đâu (checkpoint)', next: 'tách ba nhánh cùng lúc.'},
    {t: 'Kafka → Bronze và Silver, tách lỗi ra riêng', wait: '2 đến 3 giây', clock: '', inp: 'các tin của lượt này, đã có kết luận',
      A: {t: 'A → Kho bản gốc (Bronze)', what: 'Spark chép mọi tin từ Kafka, đúng từng chữ, kể cả tin hỏng. Còn bản gốc thì còn làm lại được.', out: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}\nnguyên văn tin JSON` : none, writes: 'bronze.stay_events_raw'},
      B: {t: 'B → Kho đã làm sạch (Silver)', what: 'làm từ chính các tin Spark vừa kiểm tra ở bước 3: chữ đổi thành ngày và số, mã đổi thành tên, tin trùng bị bỏ. Stream ghi thẳng, không đọc lại Bronze, để kịp trong vài giây.', out: r ? `${r.stay_id} | ${kind} | ${day(r.event_day)}\n${person(r)} | ${r.diagnosis}` : none, writes: 'silver.stay_events'},
      C: {t: 'C → Cách ly', what: 'tin bị loại, giữ lại kèm lý do.', out: 'tin này hợp lệ nên không vào đây', writes: 'silver.stay_events_rejected'},
      next: 'đưa sang hai kho trả lời nhanh.'},
    {t: 'Đưa ra để trả lời, hai nhánh', wait: 'cuối cùng lượt đó', clock: done, inp: 'các tin của lượt này',
      A: {t: 'A → Số tức thời (ClickHouse)', what: 'một dòng cho mỗi tin, kèm kết luận, để đếm thật nhanh.', out: live ? `đã nhận ${number(total)} tin\nhợp lệ ${number(live.totals.ACCEPTED || 0)}` : none, writes: 'hospital.stay_events'},
      B: {t: 'B → Từng ca (MongoDB)', what: 'nguyên hồ sơ của mỗi tin, để tra theo mã ca.', out: r ? `stay_id: ${r.stay_id}` : none, writes: 'stay_events'},
      next: 'website hỏi lại và thấy ngay.'},
    {t: 'Hiện lên màn hình', wait: 'trang hỏi lại mỗi 3 giây', clock: '',
      what: live?.delay_seconds ? `Đo thật trong 10 phút vừa qua: một nửa số tin được xử lý xong trong vòng ${live.delay_seconds.toLocaleString('vi-VN')} giây kể từ lúc gửi.` : 'Trang Trực tiếp hiện thời gian từ lúc gửi đến lúc xử lý xong.',
      inp: 'ClickHouse (con số), MongoDB (chi tiết ca)', out: r ? `trang Trực tiếp:\n${sent} ${kind}, ${person(r)}\n${r.hospital_name}` : none, writes: 'không ghi, chỉ đọc', next: 'ghép với số lịch sử.'},
    {t: 'Ghép với Gold của luồng batch', wait: 'Trino trả lời trong vài giây', clock: '',
      what: 'Stream không ghi Gold. Gold đã được batch đếm sẵn từ bảng silver.stays. Hai luồng gặp nhau ở website: Gold cho biết hết ngày 31/03/2026 có bao nhiêu người đang nằm viện, stream cộng ca nhập và trừ ca ra kể từ đó.',
      inp: 'Gold: số người cuối ngày 31/03\nClickHouse: nhập và ra từ 01/04', out: 'trang Tổng quan:\nsố người đang nằm viện,\nbiểu đồ có vạch chia batch và stream', writes: 'không ghi, chỉ đọc', next: 'hết, quay lại bước 1 với sự kiện mới nhất.'}];
}

const BATCH = [
  {t: 'Hồ sơ nội trú đã công bố', wait: 'nguồn ra file mới mỗi tháng', clock: '',
    what: 'DATASUS (Bộ Y tế Brazil) công bố hồ sơ nội trú đã ẩn danh của bang São Paulo, mỗi tháng một file. Nhóm dùng 21 file và không thêm trường nào.',
    inp: 'bệnh viện gửi hồ sơ thanh toán', out: '21 file tháng\n5.200.350 hồ sơ', writes: 'máy chủ của DATASUS', next: 'tải về kho trong cụm máy.'},
  {t: 'Nguồn → Bronze: chép nguyên văn', wait: 'vài phút', clock: '',
    what: 'Bronze lấy từ 21 file của DATASUS. Chỉ đọc 29 cột cần dùng. Ngày sinh, mã bưu chính, số hồ sơ và các cột riêng tư khác không bao giờ được đọc. Giá trị giữ nguyên dạng chữ như nguồn.',
    inp: '21 file tháng', out: '5.200.350 dòng, đúng như nguồn', writes: 'bronze.claims_raw', next: 'làm sạch, tách dòng dùng được và dòng để riêng.'},
  {t: 'Bronze → Silver: làm sạch', wait: 'cả job batch mất 809 giây', clock: '', inp: 'đọc lại bảng bronze.claims_raw\n5.200.350 dòng, toàn bộ là chữ',
    A: {t: 'A → Kho đã làm sạch (Silver)', what: 'Spark đọc Bronze, đổi chữ thành ngày và số, đổi mã thành tên theo bảng chính thức, chỉ giữ ca nhập viện trước 01/04/2026.', out: '3.709.227 ca\nca từ 01/04 để dành cho stream phát lại', writes: 'silver.stays'},
    B: {t: 'B → Cách ly', what: 'không xoá âm thầm, dòng nào để riêng cũng kèm lý do.', out: '92.819 hồ sơ nối tiếp của ca nằm dài\n53 giới tính sai, 15 tuổi vô lý', writes: 'silver.stays_rejected'},
    next: 'đếm sẵn thành số liệu.'},
  {t: 'Silver → Gold: đếm sẵn', wait: 'cùng job batch', clock: '',
    what: 'Spark đọc Silver, gom các ca giống nhau rồi đếm: theo ngày, tháng, nhóm bệnh, thủ thuật và bệnh viện. Hàng triệu ca thành vài bảng nhỏ để trả lời nhanh. Mỗi lần chạy ghi đè, nên chạy lại không bị nhân đôi.',
    inp: 'đọc bảng silver.stays\n3.709.227 ca', out: 'số ca, số ngày nằm, tử vong, ICU, viện phí\ncủa 636 bệnh viện', writes: 'gold.stays_daily, gold.stays_monthly, …', next: 'trả lời câu hỏi lịch sử.'},
  {t: 'Hỏi lịch sử', wait: 'Trino trả lời trong vài giây', clock: '',
    what: 'Website gửi câu hỏi SQL, Trino đọc kho Gold trên MinIO và trả lời.',
    inp: 'mỗi tháng có bao nhiêu ca?', out: 'trang Lịch sử: 01/2025 đến 03/2026', writes: 'không ghi, chỉ đọc', next: 'dùng kho sạch để học mô hình.'},
  {t: 'Học mô hình dự đoán', wait: 'khoảng 8 phút', clock: '',
    what: 'Mạng nơ-ron học từ ca nửa cuối 2025 và được kiểm tra trên ca đầu 2026 nó chưa từng thấy. Chỉ dùng điều biết lúc nhập viện.',
    inp: 'silver.stays\nhọc 501.052 ca, kiểm tra 499.986 ca', out: 'AUC 0,866\nđoán theo chuyên khoa chỉ được 0,701', writes: 'file mô hình trên MinIO', next: 'hết, quay lại bước 1.'}];

function bad(r) {
  const reason = r ? r.reasons.map(code => REASON[code] || code).join(', ') : '', none = 'đang chờ ca lỗi đầu tiên';
  const name = r ? r.stay_id || 'tin không đọc được mã ca' : none, sent = r ? time(r.sent_at) : '';
  return [
    {t: 'Cố ý làm hỏng một bản sao', wait: 'sau mỗi 20 sự kiện thật, hoặc khi bấm nút', clock: sent,
      what: 'Bộ gửi chép một sự kiện thật rồi làm hỏng bản chép, và ghi vào sổ: lỗi gì, nằm ở vị trí nào trong Kafka. Có 9 loại lỗi. Sổ này Spark không được xem.',
      inp: 'một sự kiện thật', out: r ? `${name}\nlỗi: ${reason}` : none, writes: 'sổ lỗi đã gửi', next: 'gửi lẫn vào dòng sự kiện thật.'},
    {t: 'Đi chung đường với dữ liệu thật', wait: 'mỗi lượt khoảng 6 đến 10 giây', clock: '',
      what: 'Spark không được báo trước tin nào hỏng. Nó kiểm tra mọi tin bằng cùng một bộ quy tắc, và tin hỏng không làm dừng luồng.',
      inp: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}` : none, out: r ? `BỊ LOẠI\nlý do: ${reason}` : none, writes: 'điểm đánh dấu đã đọc tới đâu (checkpoint)', next: 'giữ lại bằng chứng, không tính vào thống kê.'},
    {t: 'Giữ lại, không xoá', wait: '2 đến 3 giây', clock: '', inp: 'tin đã có kết luận',
      A: {t: 'A → Cách ly (Silver)', what: 'tin bị loại kèm lý do, để người kiểm tra.', out: r ? `${name}\n${reason}` : none, writes: 'silver.stay_events_rejected'},
      B: {t: 'B → Kho bản gốc (Bronze)', what: 'bản gốc vẫn còn, nên sửa quy tắc xong có thể xử lý lại.', out: 'nguyên văn tin đã nhận', writes: 'bronze.stay_events_raw'},
      C: {t: 'C → Kết luận (ClickHouse)', what: 'ghi kết luận theo vị trí trong Kafka. Tin trùng và tin trễ cũng có kết luận ở đây.', out: r ? `ngăn ${r.partition}, số thứ tự ${r.offset}\nREJECTED` : none, writes: 'hospital.stay_events'},
      next: 'so với sổ lỗi đã gửi.'},
    {t: 'Đối chiếu sổ với kết luận', wait: 'quá 120 giây chưa thấy thì tính là lọt', clock: r ? time(r.processed_at) : '',
      what: 'Website so từng dòng trong sổ với kết luận của Spark ở đúng vị trí đó. Khớp thì "Đã bắt", không khớp thì "Lọt" và hiện ra ngay.',
      inp: 'sổ lỗi đã gửi\nkết luận trong ClickHouse', out: 'trang Dữ liệu lỗi:\nđã gửi, đã bắt, đang chờ, lọt', writes: 'không ghi, chỉ đọc', next: 'hết, quay lại bước 1 với ca lỗi mới nhất.'}];
}

const published = row => Object.entries(row).map(([name, value]) => `${name} = ${value}`).join('\n');
const cleaned = r => [`mã ca: ${r.stay_id}`, `chuyên khoa: ${SPECIALTY[r.specialty] || r.specialty}`, `người bệnh: ${person(r)}`, `nhập viện: ${day(r.admitted_on)}`,
  r.discharged_on && `ra viện: ${day(r.discharged_on)}, nằm ${r.stay_days} ngày`, `bệnh: ${r.diagnosis}`, r.died != null && (r.died ? 'tử vong' : 'còn sống khi ra viện')].filter(Boolean).join('\n');

/** Where Bronze, Silver and Gold come from: [{layer, t, from, what, out, writes}]. trace is the answer of /api/trace. */
export function origins(mode, trace) {
  const batch = trace?.batch, stream = trace?.stream, gold = batch?.gold, wait = 'đang đọc từ kho…';
  if (mode === 'batch') return [
    {layer: 'bronze', t: 'Bronze', from: '21 file tháng của DATASUS', what: 'Spark chép nguyên văn, mọi giá trị vẫn là chữ và mã.', out: batch ? published(batch.bronze) : wait, writes: 'bronze.claims_raw'},
    {layer: 'silver', t: 'Silver', from: 'bảng Bronze bên trái', what: 'Spark đổi mã thành tên, chữ thành ngày và số, tính số ngày nằm, tách dòng lỗi ra riêng.', out: batch ? cleaned(batch.silver) : wait, writes: 'silver.stays'},
    {layer: 'gold', t: 'Gold', from: 'bảng Silver bên trái', what: 'Spark gom mọi ca cùng ngày, cùng chuyên khoa rồi đếm. Ca bên trái là một trong số này.',
      out: gold ? `${SPECIALTY[gold.specialty]}, ngày ${day(gold.day)}\nra viện: ${number(gold.discharges)} ca\nnhập viện: ${number(gold.admissions)} ca\ntử vong: ${number(gold.deaths)}\nđang nằm cuối ngày: ${number(gold.in_hospital)}` : wait,
      writes: 'gold.stays_daily và các bảng tháng, bệnh, thủ thuật, bệnh viện'}];
  return [
    {layer: 'bronze', t: 'Bronze', from: 'hàng đợi Kafka', what: 'Spark chép nguyên văn từng tin, kể cả tin hỏng.', out: stream ? published(stream.bronze) : wait, writes: 'bronze.stay_events_raw'},
    {layer: 'silver', t: 'Silver', from: 'chính các tin đó, sau khi Spark kiểm tra', what: 'Đổi mã thành tên, chữ thành ngày và số, bỏ tin trùng. Tin lỗi sang bảng cách ly. Cùng bộ quy tắc với batch.', out: stream ? cleaned(stream.silver) : wait, writes: 'silver.stay_events'},
    {layer: 'gold', t: 'Gold', from: 'bảng silver.stays của luồng batch, không phải từ stream', what: 'Stream không ghi Gold. Số tức thời được đếm ở ClickHouse, rồi website cộng với Gold.',
      out: gold ? `ví dụ ${SPECIALTY[gold.specialty]}, ngày ${day(gold.day)}\nđang nằm cuối ngày: ${number(gold.in_hospital)}\n(batch đếm từ Silver)` : wait, writes: 'gold.stays_daily (batch ghi)'}];
}
