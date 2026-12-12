import {$, clock, el, get, num, outcome, page, poll, reasons} from './common.js';
import {bars} from './charts.js';
import {FAULT, HANDLING, REASON} from './words.js';

page('quality.html');
const RESULT = {CAUGHT: ['Đã bắt', 'good'], WAITING: ['Đang chờ', 'warn'], MISSED: ['Lọt', 'bad']};
const tag = code => el('span', {class: `tag ${RESULT[code][1]}`}, RESULT[code][0]);
let newest = null;

async function load() {
  const data = await get('/api/quality'), judged = data.sent - data.waiting;
  $('headline').textContent = !data.sent ? 'Chưa có ca lỗi nào được gửi' : data.missed ? `Hệ thống bắt được ${num(data.caught)} trong ${num(judged)} ca lỗi, lọt ${num(data.missed)}`
    : judged ? `Hệ thống bắt được cả ${num(judged)} ca lỗi đã gửi` : 'Đang chờ hệ thống kiểm tra các ca lỗi';
  $('kinds').replaceChildren(...data.kinds.map(k => el('tr', {}, el('td', {}, FAULT[k.kind]), el('td', {}, HANDLING[k.kind] || 'Loại khỏi thống kê, giữ lại kèm lý do'),
    el('td', {class: 'n'}, num(k.sent)), el('td', {class: 'n'}, num(k.caught)), el('td', {class: 'n'}, num(k.waiting)), el('td', {class: 'n'}, k.missed ? el('span', {class: 'tag bad'}, num(k.missed)) : '0'))));
  $('faults').replaceChildren(...data.faults.slice(0, 18).map(f => el('tr', {class: newest != null && f.number > newest && 'new'}, el('td', {}, clock(new Date(f.sent_at * 1000))), el('td', {}, FAULT[f.kind], f.manual ? [el('br'), el('small', {}, 'gửi bằng nút bấm')] : ''),
    el('td', {}, f.stay_id), el('td', {}, f.outcome ? outcome(f) : '–'), el('td', {}, reasons(f.reasons) || '–'), el('td', {}, tag(f.result)))));
  newest = data.faults[0]?.number ?? 0;
  const {ALL: all = 0, LONG_STAY_CONTINUATION: next = 0, ...wrong} = data.source, list = object => Object.entries(object).sort((a, b) => b[1] - a[1]).map(([code, value]) => ({name: REASON[code] || code, value}));
  $('source-note').textContent = `${num(all)} hồ sơ đã nạp. ${num(next)} hồ sơ là phần nối tiếp của ca nằm dài, được để riêng để không đếm hai lần, không phải lỗi.`;
  const none = box => $(box).replaceChildren(el('p', {class: 'note'}, 'Không gặp lỗi nào.'));
  Object.keys(wrong).length ? bars($('source'), list(wrong)) : none('source');
  Object.keys(data.stream_source_errors).length ? bars($('natural'), list(data.stream_source_errors)) : none('natural');
}

$('send').addEventListener('click', async () => {
  const button = $('send');
  button.disabled = true;
  $('sent').textContent = 'Đang gửi';
  try {
    const {sent} = await get('/api/faults', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}'});
    $('sent').textContent = `Đã gửi ${sent.length} ca lỗi lúc ${clock(new Date())}. Kết quả hiện ở bảng dưới sau khoảng nửa phút.`;
    await load();
  } catch (error) { $('sent').textContent = `Chưa gửi được: ${error.message}`; }
  button.disabled = false;
});

poll(load, 3);
