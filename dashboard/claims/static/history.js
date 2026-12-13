import {$, el, figures, get, nice, num, page, percent, poll} from './common.js';
import {bars, lines} from './charts.js';
import {GROUP, PROCEDURE, SPECIALTY} from './words.js';

page('history.html');
const one = value => value.toLocaleString('vi-VN', {maximumFractionDigits: 1, minimumFractionDigits: 1});
const share = key => [r => 100 * r[key] / r.stays, v => `${one(v)}%`];
const CHOICES = {
  stays: ['Số ca', r => r.stays, num], days: ['Ngày nằm trung bình', r => r.stay_days / r.stays, one], long: ['Nằm quá 3 ngày', ...share('long_stays')],
  deaths: ['Tử vong', ...share('deaths')], icu: ['Có nằm ICU', ...share('icu_stays')], urgent: ['Vào cấp cứu', ...share('urgent')], cost: ['Viện phí trung bình', r => r.cost / r.stays, v => `R$ ${num(v)}`]};
let data, choice = 'stays';

const add = rows => rows.reduce((sum, r) => Object.fromEntries(Object.keys(r).map(k => [k, typeof r[k] === 'number' ? (sum[k] || 0) + r[k] : r[k]])), {});

function draw() {
  const [name, value, format] = CHOICES[choice];
  $('pick').replaceChildren(...Object.entries(CHOICES).map(([key, [text]]) => el('button', {type: 'button', 'aria-pressed': String(key === choice), onclick: () => { choice = key; draw(); }}, text)));
  $('months-title').textContent = `${name} theo tháng`;
  lines($('months'), {labels: data.months.map(r => `${r.month.slice(5, 7)}/${r.month.slice(2, 4)}`), format, height: 220, title: `${name} theo tháng`, series: [{name: name.toLowerCase(), color: '#257de0', values: data.months.map(value)}]});
  const rows = (list, label) => list.map(r => ({name: label(r), value: value(r), note: `${num(r.stays)} ca`})).sort((a, b) => b.value - a.value);
  bars($('diagnoses'), rows(data.diagnoses, r => GROUP[r.diagnosis_group] || r.diagnosis_group).slice(0, 10), {format});
  bars($('specialties'), rows(data.specialties, r => SPECIALTY[r.specialty] || r.specialty), {format});
  const bands = [...new Set(data.ages.map(r => r.age_band))].sort((a, b) => parseInt(a) - parseInt(b));
  bars($('ages'), bands.map(band => { const r = add(data.ages.filter(a => a.age_band === band)); return {name: `${band} tuổi`, value: value(r), note: `${num(r.stays)} ca`}; }), {format});
}

poll(async () => {
  data = await get('/api/history');
  const all = add(data.months);
  $('headline').textContent = `${num(all.stays)} ca nội trú ở ${num(data.hospital_count)} bệnh viện`;
  figures('figures', [['Ngày nằm trung bình', one(all.stay_days / all.stays)], ['Nằm quá 3 ngày', percent(all.long_stays, all.stays)], ['Tử vong', percent(all.deaths, all.stays)], ['Có nằm ICU', percent(all.icu_stays, all.stays)]]);
  draw();
  const row = (name, title, ...cells) => el('tr', {}, el('td', {title, class: 'cut'}, name), cells.map(c => el('td', {class: 'n'}, c)));
  $('procedures').replaceChildren(...data.procedures.slice(0, 10).map(r => row(PROCEDURE[r.procedure_code] || nice(r.name), r.name, num(r.stays), one(r.stay_days / r.stays), percent(r.deaths, r.stays))));
  $('hospitals').replaceChildren(...data.hospitals.slice(0, 10).map(r => row(nice(r.name), r.name, num(r.stays), one(r.stay_days / r.stays), percent(r.deaths, r.stays))));
}, 600);
