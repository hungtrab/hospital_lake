import {$, day, el, figures, get, longDay, nice, num, page, percent, poll} from './common.js';
import {bars, columns} from './charts.js';
import {L, LOCALE} from './lang.js';
import {GROUP, PROCEDURE, SPECIALTY} from './words.js';

page('history.html');
const one = value => value.toLocaleString(LOCALE, {maximumFractionDigits: 1, minimumFractionDigits: 1});
const share = key => [r => 100 * r[key] / r.stays, v => `${one(v)}%`];
const CHOICES = {
  stays: [L('Stays', 'Số ca'), r => r.stays, num], days: [L('Mean days', 'Ngày nằm trung bình'), r => r.stay_days / r.stays, one], long: [L('Over 3 days', 'Nằm quá 3 ngày'), ...share('long_stays')],
  deaths: [L('Deaths', 'Tử vong'), ...share('deaths')], icu: ['ICU', ...share('icu_stays')], urgent: [L('Urgent', 'Cấp cứu'), ...share('urgent')], cost: [L('Mean cost', 'Viện phí trung bình'), r => r.cost / r.stays, v => `R$ ${num(v)}`]};
let data, months, choice = 'stays';

const add = rows => rows.reduce((sum, r) => Object.fromEntries(Object.keys(r).map(k => [k, typeof r[k] === 'number' ? (sum[k] || 0) + r[k] : r[k]])), {});

function draw() {
  const [name, value, format] = CHOICES[choice];
  $('pick').replaceChildren(...Object.entries(CHOICES).map(([key, [text]]) => el('button', {type: 'button', 'aria-pressed': String(key === choice), onclick: () => { choice = key; draw(); }}, text)));
  $('months-title').textContent = L(`${name} per month`, `${name} theo tháng`);
  columns($('months'), {labels: months.map(r => `${r.month.slice(5, 7)}/${r.month.slice(2, 4)}`), format, height: 210, wide: 46, title: $('months-title').textContent, name: '', values: months.map(value)});
  const rows = (list, label) => list.map(r => ({name: label(r), value: value(r), note: L(`${num(r.stays)} stays`, `${num(r.stays)} ca`)})).sort((a, b) => b.value - a.value);
  bars($('diagnoses'), rows(data.diagnoses, r => GROUP[r.diagnosis_group] || r.diagnosis_group).slice(0, 8), {format});
  bars($('specialties'), rows(data.specialties, r => SPECIALTY[r.specialty] || r.specialty), {format});
  const bands = [...new Set(data.ages.map(r => r.age_band))].sort((a, b) => parseInt(a) - parseInt(b));
  bars($('ages'), bands.map(band => { const r = add(data.ages.filter(a => a.age_band === band)); return {name: band, value: value(r), note: L(`${num(r.stays)} stays`, `${num(r.stays)} ca`)}; }), {format});
}

poll(async () => {
  data = await get('/api/history');
  const all = add(data.months), end = new Date(Date.parse(data.until) + 864e5);
  $('period').textContent = L(`1 January 2025 to ${longDay(data.until)}`, `01/01/2025 đến ${day(data.until)}`);
  months = data.months.filter(r => Date.UTC(r.month.slice(0, 4), r.month.slice(5, 7), 1) <= end);       // a running month would look like a collapse
  figures('figures', [['bed', 't', num(all.stays), L('Stays', 'Ca nội trú'), L(`${num(data.hospital_count)} hospitals`, `${num(data.hospital_count)} bệnh viện`)], ['clock', 'b', one(all.stay_days / all.stays), CHOICES.days[0]],
    ['home', 'y', percent(all.long_stays, all.stays), CHOICES.long[0]], ['heart', 'r', percent(all.deaths, all.stays), CHOICES.deaths[0]]]);
  draw();
  const row = (name, title, ...cells) => el('tr', {}, el('td', {title, class: 'cut'}, name), cells.map(c => el('td', {class: 'n'}, c)));
  for (const id of ['procedures-head', 'hospitals-head']) $(id).replaceChildren(el('tr', {}, el('th'), [CHOICES.stays[0], L('Days', 'Ngày nằm'), CHOICES.deaths[0]].map(name => el('th', {class: 'n'}, name))));
  $('procedures').replaceChildren(...data.procedures.slice(0, 8).map(r => row(PROCEDURE[r.procedure_code] || nice(r.name), r.name, num(r.stays), one(r.stay_days / r.stays), percent(r.deaths, r.stays))));
  $('hospitals').replaceChildren(...data.hospitals.slice(0, 8).map(r => row(nice(r.name), r.name, num(r.stays), one(r.stay_days / r.stays), percent(r.deaths, r.stays))));
}, 600);
