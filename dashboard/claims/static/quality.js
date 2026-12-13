import {$, clock, el, figures, get, num, page, poll} from './common.js';
import {bars} from './charts.js';
import {L} from './lang.js';
import {FAULT, HANDLING, REASON} from './words.js';

page('quality.html');
const RESULT = {CAUGHT: [L('Caught', 'Đã bắt'), 'good'], WAITING: [L('Checking', 'Đang kiểm tra'), 'warn'], MISSED: [L('Missed', 'Lọt'), 'bad']};
const tag = (code, count = '') => el('span', {class: `tag ${RESULT[code][1]}`}, `${RESULT[code][0]} ${count}`.trim());
let newest = null;

async function load() {
  const data = await get('/api/quality');
  figures('figures', [['send', 'b', num(data.sent), L('Broken on purpose', 'Cố ý làm hỏng')], ['check', 't', num(data.caught), RESULT.CAUGHT[0]], ['alert', data.missed ? 'r' : 'g', num(data.missed), RESULT.MISSED[0]]]);
  $('kinds').replaceChildren(...data.kinds.map(k => el('tr', {}, el('td', {}, FAULT[k.kind]), el('td', {}, el('span', {class: 'tag'}, HANDLING[k.kind] || HANDLING.REJECTED)),
    el('td', {class: 'n'}, k.missed ? tag('MISSED', num(k.missed)) : k.waiting ? tag('WAITING') : '', ' ', el('b', {}, `${num(k.caught)}/${num(k.sent)}`)))));
  $('faults').replaceChildren(...data.faults.slice(0, 9).map(f => el('li', {class: newest != null && f.number > newest && 'new'}, el('time', {}, clock(new Date(f.sent_at * 1000))), el('span', {}, FAULT[f.kind]), tag(f.result))));
  newest = data.faults[0]?.number ?? 0;
  const {ALL: all = 0, LONG_STAY_CONTINUATION: _, ...wrong} = data.source;
  $('source-rows').textContent = L(`${num(all)} records`, `${num(all)} hồ sơ`);
  for (const [id, errors] of [['source', wrong], ['natural', data.stream_source_errors]]) {
    const rows = Object.entries(errors).sort((a, b) => b[1] - a[1]).map(([code, value]) => ({name: REASON[code] || code, value}));
    if (rows.length) bars($(id), rows); else $(id).replaceChildren(L('None', 'Chưa có'));
  }
}

$('send').addEventListener('click', async () => {
  const button = $('send');
  button.disabled = true;
  try {
    const {sent} = await get('/api/faults', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}'});
    $('sent').textContent = L(`${sent.length} sent, result in 30 s`, `Đã gửi ${sent.length}, có kết quả sau 30 giây`);
    await load();
  } catch (error) { $('sent').textContent = error.message; }
  button.disabled = false;
});

poll(load, 3);
