import {$, clock, el, figures, get, live, nice, num, numbered, outcome, page, person, reasons, utc} from './common.js';
import {columns} from './charts.js';
import {icon} from './icons.js';
import {L} from './lang.js';
import {ENDING, EVENT, GROUP, PROCEDURE, SPECIALTY} from './words.js';

page('live.html');
let seen = null;
const LOOK = {ADMISSION: ['in', 'b'], DISCHARGE: ['out', 'y']};

live.listeners.push(data => {
  const t = data.totals, all = Object.values(t).reduce((a, b) => a + b, 0);
  figures('figures', [['zap', 'b', num(all), L('Events received', 'Sự kiện đã nhận')], ['check', 't', num((t.ACCEPTED || 0) + (t.LATE || 0)), L('Valid', 'Hợp lệ')],
    ['alert', 'r', num((t.REJECTED || 0) + (t.DUPLICATE || 0)), L('Rejected or duplicate', 'Bị loại hoặc trùng')],
    ['clock', 'y', data.delay_seconds == null ? '–' : L(`${num(data.delay_seconds)} s`, `${num(data.delay_seconds)} giây`), L('From sent to shown', 'Từ lúc gửi đến lúc hiện')]]);
  const at = data.minutes.map(m => clock(utc(m.minute)).slice(0, 5));
  columns($('rate'), {labels: at, full: at, values: data.minutes.map(m => m.events), name: L('events', 'sự kiện'), height: 170, title: L('Events per minute', 'Số sự kiện mỗi phút')});
  const key = r => `${r.partition}-${r.offset}`;
  $('rows').replaceChildren(...numbered(data, data.latest).slice(0, 12).map(r => {
    const [sign, tone] = r.outcome === 'REJECTED' ? ['alert', 'r'] : LOOK[r.event_type] || ['alert', 'r'];
    return el('li', {class: seen && !seen.has(key(r)) && 'new'}, el('span', {class: `chip ${tone}`}, icon(sign)), el('span', {class: 'number'}, num(r.number)), el('time', {}, clock(utc(r.sent_at))),
      el('span', {class: 'what'}, el('b', {}, EVENT[r.event_type] || L('Unreadable', 'Không đọc được')), r.stay_id && ` ${person(r)}`, r.diagnosis && GROUP[r.diagnosis_group] && el('span', {class: 'tag'}, GROUP[r.diagnosis_group])),
      el('span', {class: 'where'}, nice(r.hospital_name)),
      r.outcome === 'ACCEPTED' ? outcome(r) : el('span', {class: `tag ${r.outcome === 'REJECTED' ? 'bad' : 'warn'}`}, reasons(r.reasons) || outcome(r).textContent),
      r.stay_id ? el('button', {class: 'iconbtn', type: 'button', 'aria-label': `${L('Open stay', 'Mở ca')} ${r.stay_id}`, title: r.stay_id, onclick: () => show(r.stay_id)}, icon('route')) : el('span'));
  }));
  seen = new Set(data.latest.map(key));
});

async function show(id) {
  const box = $('detail'), close = el('button', {type: 'button', onclick: () => box.close()}, L('Close', 'Đóng'));
  box.replaceChildren(L('Loading', 'Đang tải'));
  box.showModal();
  try {
    const data = await get(`/api/stay?id=${encodeURIComponent(id)}`), last = data.events.findLast(e => e.outcome !== 'REJECTED') || data.events.at(-1);
    if (!last) throw Object.assign(new Error(), {status: 400});
    const left = last.event_type === 'DISCHARGE';
    const facts = [[L('Hospital', 'Bệnh viện'), nice(last.hospital_name)], [L('Patient', 'Người bệnh'), person(last)], [L('Ward type', 'Chuyên khoa'), SPECIALTY[last.specialty]],
      [L('Diagnosis', 'Bệnh chính'), [GROUP[last.diagnosis_group], last.diagnosis && `${last.diagnosis} ${last.diagnosis_name}`].filter(Boolean).join(': ')],
      [L('Admission', 'Nhập viện'), last.urgent == null ? null : last.urgent ? L('Urgent', 'Cấp cứu') : L('Planned', 'Theo lịch')],
      [L('Status', 'Tình trạng'), left ? L(`${ENDING[last.ending]}, ${last.stay_days ?? '–'} days`, `${ENDING[last.ending]}, nằm ${last.stay_days ?? '–'} ngày`) : L('In hospital', 'Đang nằm viện')],
      [L('Procedure', 'Thủ thuật'), PROCEDURE[last.procedure_code] || nice(last.procedure_name)], [L('ICU days', 'Số ngày ICU'), left ? last.icu_days : null], [L('Cost', 'Viện phí'), last.cost == null ? null : `R$ ${num(last.cost)}`]];
    box.replaceChildren(el('header', {}, el('h2', {}, data.stay_id), close),
      el('table', {}, el('tbody', {}, facts.filter(([, v]) => v != null && v !== '').map(([name, value]) => el('tr', {}, el('th', {}, name), el('td', {}, String(value)))))),
      el('ul', {class: 'feed short'}, data.events.map(e => el('li', {}, el('time', {}, clock(utc(e.sent_at))), el('b', {}, EVENT[e.event_type] || '–'), el('span', {}, outcome(e), ' ', reasons(e.reasons))))),
      data.documents?.length ? el('details', {}, el('summary', {}, 'MongoDB'), el('pre', {}, JSON.stringify(data.documents, null, 2))) : '');
  } catch (error) {
    box.replaceChildren(el('header', {}, el('p', {}, error.status === 400 ? L('No live stay with this ID', 'Không có ca trực tiếp nào với mã này') : error.message), close));
  }
}

$('find').addEventListener('submit', event => { event.preventDefault(); show($('stay').value.trim()); });
