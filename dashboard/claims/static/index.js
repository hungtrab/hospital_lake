import {$, day, figures, get, longDay, num, page, poll} from './common.js';
import {AMBER, TEAL, bars, lines} from './charts.js';
import {L} from './lang.js';
import {GROUP, SPECIALTY} from './words.js';

page('index.html');

poll(async () => {
  const data = await get('/api/overview'), rows = data.days, today = rows.filter(r => r.live).at(-1), count = value => value == null ? '–' : num(value);
  $('today').textContent = longDay(today?.day || rows.at(-1)?.day);
  figures('figures', [['bed', 't', num(data.total), L('In hospital now', 'Đang nằm viện')], ['in', 'b', count(today?.admissions), L('Admitted today', 'Nhập viện hôm nay')],
    ['out', 'y', count(today?.discharges), L('Discharged today', 'Ra viện hôm nay')], ['heart', 'r', count(today?.deaths), L('Deaths today', 'Tử vong hôm nay')]]);
  // The running day is not complete yet; as a point of a daily line it would look like a collapse.
  const whole = today ? rows.slice(0, -1) : rows, split = whole.findIndex(r => r.live);
  const labels = whole.map(r => day(r.day).slice(0, 5)), full = whole.map(r => day(r.day));
  lines($('inside'), {labels, full, split, zero: false, title: L('People in hospital per day', 'Số người đang nằm viện theo ngày'), series: [{name: L('in hospital', 'đang nằm viện'), color: TEAL, values: whole.map(r => r.in_hospital)}]});
  lines($('moves'), {labels, full, split, title: L('Admitted and discharged per day', 'Nhập viện và ra viện theo ngày'), series: [{name: L('Admitted', 'Nhập viện'), color: TEAL, values: whole.map(r => r.admissions)}, {name: L('Discharged', 'Ra viện'), color: AMBER, values: whole.map(r => r.discharges)}]});
  bars($('wards'), Object.entries(data.in_hospital).filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]).slice(0, 8).map(([code, value]) => ({name: SPECIALTY[code] || code, value})));
  const since = new Date(Date.parse(data.batch_until) + 864e5).toISOString();
  $('groups-title').textContent = L(`Reasons for admission since ${longDay(since)}`, `Lý do nhập viện từ ${day(since).slice(0, 5)}`);
  bars($('groups'), data.groups.map(r => ({name: GROUP[r.name] || r.name, value: r.events})));
}, 10);
