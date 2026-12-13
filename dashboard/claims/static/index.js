import {$, day, el, figures, get, longDay, num, page, poll} from './common.js';
import {AMBER, TEAL, bars, lines} from './charts.js';
import {L} from './lang.js';
import {change, lastWeek, shown, smooth, yearBefore} from './overview-data.js';
import {GROUP, SPECIALTY} from './words.js';

page('index.html');

const GREY = '#9aa8b4';
const RANGE_NAMES = {weeks: L('Last 8 weeks', '8 tuần gần nhất'), months: L('Last 6 months', '6 tháng gần nhất'), all: L('Since January 2025', 'Từ tháng 1/2025')};
let range = location.hash.slice(1) in RANGE_NAMES ? location.hash.slice(1) : 'weeks', data = null;

function draw() {
  if (!data) return;
  const rows = data.days, today = rows.filter(r => r.live).at(-1), count = value => value == null ? '–' : num(value);
  // The running day is not complete yet; as a point of a daily line it would look like a collapse.
  const whole = today ? rows.slice(0, -1) : rows;
  const lastYear = yearBefore(rows).at(-1);
  const week = key => {
    const w = lastWeek(whole, key), c = change(w.now, w.before);
    return L(`Last 7 days ${num(w.now)}${c ? `, ${c} vs a year before` : ''}`, `7 ngày qua ${num(w.now)}${c ? `, ${c} so với năm trước` : ''}`);
  };
  const inside = change(data.total, lastYear?.in_hospital);
  $('today').textContent = longDay(today?.day || rows.at(-1)?.day);
  figures('figures', [
    ['bed', 't', num(data.total), L('In hospital now', 'Đang nằm viện'), inside && L(`${inside} vs ${longDay(lastYear.day)}`, `${inside} so với ${day(lastYear.day)}`)],
    ['in', 'b', count(today?.admissions), L('Admitted today', 'Nhập viện hôm nay'), week('admissions')],
    ['out', 'y', count(today?.discharges), L('Discharged today', 'Ra viện hôm nay'), week('discharges')],
    ['heart', 'r', count(today?.deaths), L('Deaths today', 'Tử vong hôm nay'), week('deaths')]]);
  $('range').replaceChildren(...Object.entries(RANGE_NAMES).map(([key, text]) =>
    el('button', {type: 'button', 'aria-pressed': String(key === range), onclick: () => { range = key; history.replaceState(null, '', `#${key}`); draw(); }}, text)));

  const view = shown(whole, range), split = view.findIndex(r => r.live);
  // Over months the weekly rhythm hides the trend, so long ranges show 7-day averages.
  const long = range !== 'weeks', even = values => long ? smooth(values).slice(-view.length) : values.slice(-view.length);
  const all = key => whole.map(r => r[key]), old = key => yearBefore(whole).map(r => r?.[key] ?? null);
  const average = long ? L(' (7-day average)', ' (trung bình 7 ngày)') : '';
  const labels = view.map(r => range === 'all' ? day(r.day).slice(3) : day(r.day).slice(0, 5)), full = view.map(r => day(r.day));
  lines($('inside'), {labels, full, split, zero: false, title: L('People in hospital per day', 'Số người đang nằm viện theo ngày'), series: [
    {name: L('in hospital', 'đang nằm viện') + average, color: TEAL, values: even(all('in_hospital'))},
    {name: L('a year before', 'năm trước') + average, color: GREY, values: even(old('in_hospital'))}]});
  lines($('moves'), {labels, full, split, title: L('Admitted and discharged per day', 'Nhập viện và ra viện theo ngày'), series: [
    {name: L('Admitted', 'Nhập viện') + average, color: TEAL, values: even(all('admissions'))},
    {name: L('Discharged', 'Ra viện') + average, color: AMBER, values: even(all('discharges'))}]});
  bars($('wards'), Object.entries(data.in_hospital).filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1]).slice(0, 8).map(([code, value]) => ({name: SPECIALTY[code] || code, value})));
  const since = new Date(Date.parse(data.batch_until) + 864e5).toISOString();
  $('groups-title').textContent = L(`Reasons for admission since ${longDay(since)}`, `Lý do nhập viện từ ${day(since).slice(0, 5)}`);
  bars($('groups'), data.groups.map(r => ({name: GROUP[r.name] || r.name, value: r.events})));
}

poll(async () => { data = await get('/api/overview'); draw(); }, 10);
