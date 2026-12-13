import {$, clock, el, figures, get, live, nice, num, outcome, page, reasons, utc} from './common.js';
import {columns} from './charts.js';
import {ENDING, EVENT, GROUP, PROCEDURE, SEX, SPECIALTY} from './words.js';

page('live.html');
let seen = null;

const person = r => [SEX[r.sex], r.age != null && `${r.age} tuổi`].filter(Boolean).join(', ') || '–';

live.listeners.push(data => {
  const t = data.totals, all = Object.values(t).reduce((a, b) => a + b, 0);
  figures('figures', [['Đã nhận', num(all)], ['Hợp lệ', num((t.ACCEPTED || 0) + (t.LATE || 0))], ['Trùng', num(t.DUPLICATE || 0)], ['Bị loại', num(t.REJECTED || 0)],
    ['Thời gian xử lý', data.delay_seconds == null ? '–' : `${num(data.delay_seconds)} giây`]]);
  const at = data.minutes.map(m => clock(utc(m.minute)).slice(0, 5));
  columns($('rate'), {labels: at, full: at.map(a => `Phút ${a}`), values: data.minutes.map(m => m.events), name: 'sự kiện', title: 'Số sự kiện mỗi phút'});
  const key = r => `${r.partition}-${r.offset}`;
  $('rows').replaceChildren(...data.latest.slice(0, 12).map(r => el('tr', {class: seen && !seen.has(key(r)) && 'new'},
    el('td', {}, clock(utc(r.sent_at))), el('td', {}, EVENT[r.event_type] || '–'), el('td', {}, person(r)), el('td', {}, r.stay_id ? SPECIALTY[r.specialty] || '–' : '–'),
    el('td', {title: r.diagnosis && `${r.diagnosis} ${r.diagnosis_name}`}, r.diagnosis ? GROUP[r.diagnosis_group] || '–' : '–'),
    el('td', {class: 'cut', title: nice(r.hospital_name)}, nice(r.hospital_name) || '–'),
    el('td', {}, outcome(r), r.reasons.length ? el('small', {}, ' ' + reasons(r.reasons)) : ''),
    el('td', {}, r.stay_id ? el('button', {class: 'link', onclick: () => show(r.stay_id)}, r.stay_id) : '–'))));
  seen = new Set(data.latest.map(key));
});

async function show(id) {
  const box = $('detail');
  box.replaceChildren('Đang tìm ca…');
  box.showModal();
  const close = el('button', {onclick: () => box.close()}, 'Đóng');
  try {
    const data = await get(`/api/stay?id=${encodeURIComponent(id)}`), last = data.events.findLast(e => e.outcome !== 'REJECTED') || data.events.at(-1);
    if (!last) throw new Error('Không tìm thấy ca này trong dữ liệu trực tiếp.');
    const facts = [['Bệnh viện', nice(last.hospital_name)], ['Người bệnh', person(last)], ['Chuyên khoa', SPECIALTY[last.specialty]], ['Bệnh chính', [GROUP[last.diagnosis_group], last.diagnosis && `${last.diagnosis} ${last.diagnosis_name}`].filter(Boolean).join(': ')],
      ['Nhập viện', last.urgent == null ? null : last.urgent ? 'Cấp cứu' : 'Theo lịch'], ['Kết quả', last.event_type === 'DISCHARGE' ? `${ENDING[last.ending]}, nằm ${last.stay_days ?? '–'} ngày` : 'Đang nằm viện'],
      ['Thủ thuật', PROCEDURE[last.procedure_code] || nice(last.procedure_name)], ['Số ngày ICU', last.event_type === 'DISCHARGE' ? last.icu_days : null], ['Viện phí', last.cost == null ? null : `R$ ${num(last.cost)}`]];
    box.replaceChildren(el('header', {}, el('h2', {}, `Ca ${data.stay_id}`), close),
      el('table', {}, el('tbody', {}, facts.filter(([, v]) => v != null && v !== '').map(([name, value]) => el('tr', {}, el('td', {}, name), el('td', {}, String(value)))))),
      el('h2', {style: 'margin-top:22px'}, 'Đã nhận'),
      el('table', {}, el('tbody', {}, data.events.map(e => el('tr', {}, el('td', {}, clock(utc(e.sent_at))), el('td', {}, EVENT[e.event_type] || '–'), el('td', {}, outcome(e), ' ', el('small', {}, reasons(e.reasons))))))),
      data.documents?.length ? el('details', {}, el('summary', {}, 'Bản ghi trong MongoDB'), el('pre', {}, JSON.stringify(data.documents, null, 2))) : '');
  } catch (error) {
    box.replaceChildren(el('header', {}, el('p', {}, error.message), close));
  }
}

$('find').addEventListener('submit', event => { event.preventDefault(); show($('stay').value.trim()); });
