import {$, day, el, get, num, page, poll} from './common.js';
import {bars, lines} from './charts.js';
import {GROUP, SPECIALTY} from './words.js';

page('index.html');

poll(async () => {
  const data = await get('/api/overview'), rows = data.days, today = rows.filter(r => r.live).at(-1);
  $('headline').textContent = `${num(data.total)} người đang nằm viện`;
  $('subline').textContent = `Ngày của dữ liệu: ${day(today?.day || rows.at(-1)?.day)}, cộng dồn từ phần batch và ${num(data.status.sent)} sự kiện đã nhận trực tiếp.`;
  const when = today ? `, ngày ${day(today.day).slice(0, 5)}` : '';
  $('figures').replaceChildren(...[[`Nhập viện đã nhận${when}`, today?.admissions], [`Ra viện đã nhận${when}`, today?.discharges], [`Tử vong đã nhận${when}`, today?.deaths]]
    .map(([name, value]) => el('div', {}, el('dt', {}, name), el('dd', {}, value == null ? '–' : num(value)))));
  // The running day is not complete yet; as a point of a daily line it would look like a collapse.
  const whole = today ? rows.slice(0, -1) : rows, split = whole.findIndex(r => r.live);
  const labels = whole.map(r => day(r.day).slice(0, 5)), full = whole.map(r => day(r.day));
  lines($('inside'), {labels, full, split, zero: false, title: 'Số người đang nằm viện theo ngày', series: [{name: 'đang nằm viện', color: '#257de0', values: whole.map(r => r.in_hospital)}]});
  lines($('moves'), {labels, full, split, title: 'Nhập viện và ra viện theo ngày', series: [{name: 'nhập viện', color: '#257de0', values: whole.map(r => r.admissions)}, {name: 'ra viện', color: '#f47230', values: whole.map(r => r.discharges)}]});
  bars($('wards'), Object.entries(data.in_hospital).filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]).map(([code, value]) => ({name: SPECIALTY[code] || code, value})));
  bars($('groups'), data.groups.map(r => ({name: GROUP[r.name] || r.name, value: r.events})));
}, 10);
