import {$, clock, el, get, num, outcome, page, poll} from './common.js';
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
  $('kinds').replaceChildren(...data.kinds.map(k => el('tr', {}, el('td', {}, FAULT[k.kind]), el('td', {}, HANDLING[k.kind] || 'Loại ra, giữ lại'),
    el('td', {class: 'n nowrap'}, k.missed ? [el('span', {class: 'tag bad'}, `lọt ${num(k.missed)}`), ' '] : k.waiting ? [el('span', {class: 'tag warn'}, 'đang chờ'), ' '] : '', `${num(k.caught)}/${num(k.sent)}`))));
  $('faults').replaceChildren(...data.faults.slice(0, 9).map(f => el('tr', {class: newest != null && f.number > newest && 'new'}, el('td', {}, clock(new Date(f.sent_at * 1000))), el('td', {}, FAULT[f.kind]),
    el('td', {}, f.outcome ? outcome(f) : '–'), el('td', {class: 'n'}, tag(f.result)))));
  newest = data.faults[0]?.number ?? 0;
  const {ALL: all = 0, LONG_STAY_CONTINUATION: _, ...wrong} = data.source, list = object => Object.entries(object).sort((a, b) => b[1] - a[1]).map(([code, value]) => ({name: REASON[code] || code, value}));
  $('source-title').textContent = `Lỗi có sẵn trong ${num(all)} hồ sơ gốc`;
  const none = box => $(box).replaceChildren(el('p', {class: 'note'}, 'Chưa gặp lỗi nào'));
  Object.keys(wrong).length ? bars($('source'), list(wrong)) : none('source');
  Object.keys(data.stream_source_errors).length ? bars($('natural'), list(data.stream_source_errors)) : none('natural');
}

$('send').addEventListener('click', async () => {
  const button = $('send');
  button.disabled = true;
  $('sent').textContent = 'Đang gửi';
  try {
    const {sent} = await get('/api/faults', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}'});
    $('sent').textContent = `Đã gửi ${sent.length} lỗi, chờ khoảng nửa phút`;
    await load();
  } catch (error) { $('sent').textContent = `Chưa gửi được: ${error.message}`; }
  button.disabled = false;
});

poll(load, 3);
