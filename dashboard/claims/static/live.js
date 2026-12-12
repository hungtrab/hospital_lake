import {$, clock, day, el, get, live, num, outcome, page, reasons, utc} from './common.js';
import {columns} from './charts.js';
import {ENDING, EVENT, GROUP, SEX, SPECIALTY} from './words.js';

page('live.html');
let seen = null;

const person = r => [SEX[r.sex], r.age != null && `${r.age} tuổi`].filter(Boolean).join(', ') || '–';

live.listeners.push(data => {
  const t = data.totals, all = Object.values(t).reduce((a, b) => a + b, 0);
  $('figures').replaceChildren(...[['Đã nhận', num(all)], ['Đã tính', num((t.ACCEPTED || 0) + (t.LATE || 0))], ['Trùng, bỏ qua', num(t.DUPLICATE || 0)], ['Bị loại', num(t.REJECTED || 0)],
    ['Từ lúc gửi đến lúc hiện', data.delay_seconds == null ? '–' : `${data.delay_seconds.toLocaleString('vi-VN')} giây`]]
    .map(([name, value]) => el('div', {}, el('dt', {}, name), el('dd', {}, value))));
  const at = data.minutes.map(m => clock(utc(m.minute)).slice(0, 5));
  columns($('rate'), {labels: at, full: at.map(a => `Phút ${a}`), values: data.minutes.map(m => m.events), name: 'sự kiện', title: 'Số sự kiện mỗi phút'});
  const key = r => `${r.partition}-${r.offset}`;
  $('rows').replaceChildren(...data.latest.slice(0, 14).map(r => el('tr', {class: seen && !seen.has(key(r)) && 'new'},
    el('td', {}, clock(utc(r.sent_at))),
    el('td', {class: 'nowrap'}, EVENT[r.event_type] || '–', el('br'), el('small', {}, r.event_day ? day(r.event_day) : '')),
    el('td', {class: 'nowrap'}, r.stay_id ? el('button', {class: 'link', onclick: () => show(r.stay_id)}, r.stay_id) : '–'),
    el('td', {class: 'nowrap'}, person(r), el('br'), el('small', {}, r.stay_id ? SPECIALTY[r.specialty] || '' : '')),
    el('td', {}, r.diagnosis ? `${r.diagnosis} ${r.diagnosis_name}` : '–', el('br'), el('small', {}, r.outcome === 'REJECTED' ? '' : GROUP[r.diagnosis_group] || '')),
    el('td', {}, r.hospital_name || '–'),
    el('td', {}, outcome(r), r.reasons.length ? [el('br'), el('small', {}, reasons(r.reasons))] : r.event_type === 'DISCHARGE' && r.outcome === 'ACCEPTED' ? [el('br'), el('small', {}, `${ENDING[r.ending] || ''}, nằm ${r.stay_days} ngày`)] : ''))));
  seen = new Set(data.latest.map(key));
});

async function show(id) {
  const box = $('detail');
  box.replaceChildren('Đang tìm ca…');
  box.showModal();
  const close = el('button', {onclick: () => box.close()}, 'Đóng');
  try {
    const data = await get(`/api/stay?id=${encodeURIComponent(id)}`), last = data.events.findLast(e => e.outcome !== 'REJECTED') || data.events.at(-1);
    if (!last) throw new Error('Chưa có ca này trong phần trực tiếp. Chỉ tra được ca đã phát lại từ ngày 01/04/2026.');
    const facts = [['Bệnh viện', last.hospital_name], ['Người bệnh', person(last)], ['Chuyên khoa', SPECIALTY[last.specialty]], ['Bệnh chính', `${last.diagnosis} ${last.diagnosis_name}`],
      ['Nhập viện', last.urgent == null ? null : last.urgent ? 'Cấp cứu' : 'Theo lịch'], ['Kết quả', last.event_type === 'DISCHARGE' ? `${ENDING[last.ending]}, nằm ${last.stay_days ?? '–'} ngày` : 'Đang nằm viện'],
      ['Thủ thuật', last.procedure_name], ['Số ngày ICU', last.event_type === 'DISCHARGE' ? last.icu_days : null], ['Viện phí', last.cost == null ? null : `R$ ${num(last.cost)}`]];
    box.replaceChildren(el('header', {}, el('h2', {}, `Ca ${data.stay_id}`), close),
      el('table', {}, el('tbody', {}, facts.filter(([, v]) => v != null && v !== '').map(([name, value]) => el('tr', {}, el('td', {}, name), el('td', {}, String(value)))))),
      el('h2', {style: 'margin-top:22px'}, 'Các lần nhận'),
      el('table', {}, el('tbody', {}, data.events.map(e => el('tr', {}, el('td', {}, clock(utc(e.sent_at))), el('td', {}, EVENT[e.event_type] || '–'), el('td', {}, outcome(e), ' ', el('small', {}, reasons(e.reasons))))))),
      data.documents?.length ? el('details', {}, el('summary', {}, 'Bản ghi gốc (MongoDB)'), el('pre', {}, JSON.stringify(data.documents, null, 2))) : '');
  } catch (error) {
    box.replaceChildren(el('header', {}, el('p', {}, error.message), close));
  }
}

$('find').addEventListener('submit', event => { event.preventDefault(); show($('stay').value.trim()); });
