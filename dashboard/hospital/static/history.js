// Overview › History since the first batch day (/api/gold-history, the Lambda serving view
// gold.department_daily_unified). Months as columns, batch and live in their own colour, empty
// months shown as a gap. Choose the measure and a department; click a month for its days and departments.
const HIST = {rows: [], gaps: [], metric: 'admissions', department: '', picked: null};
const histFormat = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1}), histWhole = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 0});
const histNumber = {format: v => (Math.abs(v) >= 100 ? histWhole : histFormat).format(v)};
const SOURCE_COLOR = {batch: COLORS.teal, live: COLORS.amber};
const monthName = key => new Date(key + '-01T00:00:00Z').toLocaleDateString(LOCALE, {month: 'long', year: 'numeric', timeZone: 'UTC'});
const monthShort = key => key.slice(5, 7) + '/' + key.slice(2, 4);
const dayName = day => new Date(day + 'T00:00:00Z').toLocaleDateString(LOCALE, {weekday: 'short', day: '2-digit', month: '2-digit', timeZone: 'UTC'});
const dayShort = day => day.slice(8, 10) + '/' + day.slice(5, 7);
const ddmmyyyy = day => day ? day.split('-').reverse().join('/') : '—';

function nextMonth(key) {
  const [y, m] = key.split('-').map(Number);
  return m === 12 ? `${y + 1}-01` : `${y}-${String(m + 1).padStart(2, '0')}`;
}
const metricIndex = () => HIST.metric === 'admissions' ? 2 : 3;
const selected = () => HIST.rows.filter(r => !HIST.department || r[1] === HIST.department);

// More than a week without any row: nothing was loaded for that period (same limit as GAP_DAYS in
// spark/batch/silver_to_gold.py). The day the records stop is cut off, so it is left out of the means.
const GAP_DAYS = 7;
function setRows(rows) {
  const days = [...new Set(rows.map(r => r[0]))].sort();
  HIST.gaps = days.slice(1).map((to, i) => ({from: days[i], to}))
    .filter(g => (Date.parse(g.to) - Date.parse(g.from)) / 864e5 - 1 > GAP_DAYS);
  const cut = new Set(HIST.gaps.map(g => g.from));
  HIST.rows = rows.filter(r => !cut.has(r[0]));
}

// Every month from the first to the last day, with its total, its days and the layers that answered it.
function months() {
  const rows = selected(), i = metricIndex(), byMonth = new Map();
  for (const r of rows) {
    const m = byMonth.get(r[0].slice(0, 7)) || {value: 0, days: new Set(), sources: new Set()};
    m.value += r[i]; m.days.add(r[0]); m.sources.add(r[4]); byMonth.set(r[0].slice(0, 7), m);
  }
  if (!HIST.rows.length) return [];
  const out = [], last = HIST.rows.at(-1)[0].slice(0, 7);
  for (let key = HIST.rows[0][0].slice(0, 7); key <= last; key = nextMonth(key)) {
    const m = byMonth.get(key);
    out.push(m ? {key, value: m.value, days: m.days.size, source: m.sources.has('live') ? 'live' : 'batch', both: m.sources.size > 1}
               : {key, empty: true});
  }
  return out;
}

function layerEdges() {
  const batch = HIST.rows.filter(r => r[4] === 'batch'), live = HIST.rows.filter(r => r[4] === 'live');
  return {batchTo: batch.at(-1)?.[0], liveFrom: live[0]?.[0]};
}

function monthTip(m, list) {
  const gap = HIST.gaps.find(g => g.from.slice(0, 7) <= m.key && m.key <= g.to.slice(0, 7));
  if (m.empty) return monthName(m.key) + '\n' + t('ov.hist.gapTip', {from: ddmmyyyy(gap?.from), to: ddmmyyyy(gap?.to)});
  const lines = [monthName(m.key), `${metricLabel()}: ${histNumber.format(m.value / m.days)} ${t('ov.hist.perDayShort')}`,
    t('ov.hist.tipDays', {n: m.days, total: histNumber.format(m.value)}),
    m.both ? t('ov.hist.both') : t('ov.hist.source.' + m.source)];
  const lastYear = list.find(x => x.key === (Number(m.key.slice(0, 4)) - 1) + m.key.slice(4));
  if (lastYear && !lastYear.empty && lastYear.value) {
    // Compare per day: a month the live layer covers only partly would otherwise look like a drop.
    const change = (m.value / m.days) / (lastYear.value / lastYear.days) - 1;
    lines.push(t('ov.hist.vsYear', {pct: (change >= 0 ? '+' : '') + Math.round(100 * change) + '%', month: monthName(lastYear.key)}));
  }
  return lines.join('\n');
}
const metricLabel = () => t(HIST.metric === 'admissions' ? 'dash.admit' : 'dash.discharge');

function renderControls() {
  for (const b of document.querySelectorAll('#hist-metric button')) b.setAttribute('aria-pressed', String(b.dataset.metric === HIST.metric));
  const totals = new Map();
  for (const r of HIST.rows) totals.set(r[1], (totals.get(r[1]) || 0) + r[2]);
  const departments = [...totals.keys()].sort((a, b) => totals.get(b) - totals.get(a));
  $('hist-departments').replaceChildren(...['', ...departments].map(d => {
    const b = el('button', d ? departmentName(d) : t('ov.hist.all')); b.type = 'button';
    b.setAttribute('aria-pressed', String(d === HIST.department));
    b.addEventListener('click', () => { HIST.department = d; render(); });
    return b;
  }));
}

function renderSummary(list) {
  const full = list.filter(m => !m.empty), total = full.reduce((a, m) => a + m.value, 0), days = full.reduce((a, m) => a + m.days, 0);
  const peak = full.reduce((a, m) => !a || m.value / m.days > a.value / a.days ? m : a, null);
  const edges = layerEdges();
  $('hist-total').textContent = histNumber.format(total);
  $('hist-per-day').textContent = days ? histNumber.format(total / days) : '—';
  $('hist-peak').textContent = peak ? monthName(peak.key) : '—';
  $('hist-layers').textContent = t('ov.hist.layers', {batch: ddmmyyyy(edges.batchTo), live: ddmmyyyy(edges.liveFrom)});
}

// Where the records stop and resume, and the first month the speed layer answers.
function chartMarks(list) {
  const marks = [], at = day => list.findIndex(m => m.key === day.slice(0, 7));
  for (const gap of HIST.gaps) {
    const first = list.findIndex(m => m.empty && m.key >= gap.from.slice(0, 7)), next = at(gap.to);
    if (first < 0 || next < first) continue;
    marks.push({index: first, text: t('ov.hist.dataTo', {date: dayShort(gap.from)}), align: 'end'});
    marks.push({index: next, text: t('ov.hist.dataFrom', {date: dayShort(gap.to)})});
  }
  const liveFrom = layerEdges().liveFrom, live = liveFrom ? at(liveFrom) : -1;
  if (live > 0 && !marks.some(m => m.index === live)) marks.push({index: live, text: t('ov.hist.liveFrom', {date: dayShort(liveFrom)})});
  return marks;
}

function render() {
  if (!HIST.rows.length) return empty($('c-history'), t('ov.noData'));
  renderControls();
  const list = months();
  // Columns are the mean per day: a month the data covers only partly stays comparable.
  chartPick($('c-history'), list.map(m => ({key: m.key, label: monthShort(m.key), value: m.empty ? 0 : m.value / m.days, empty: m.empty,
    color: SOURCE_COLOR[m.source], tip: monthTip(m, list)})), {picked: HIST.picked, marks: chartMarks(list), every: 3, onPick: key => {
      HIST.picked = HIST.picked === key ? null : key; render();
      if (HIST.picked) $('hist-detail').scrollIntoView({block: 'nearest', behavior: 'smooth'});
    }});
  renderSummary(list);
  renderMonth();
}

// The picked month: one column per day, and the departments of that month.
function renderMonth() {
  const box = $('hist-detail');
  box.hidden = !HIST.picked;
  if (!HIST.picked) return;
  const i = metricIndex(), inMonth = HIST.rows.filter(r => r[0].startsWith(HIST.picked));
  const days = new Map();
  for (const r of inMonth) if (!HIST.department || r[1] === HIST.department) {
    const d = days.get(r[0]) || {value: 0, source: r[4]}; d.value += r[i]; days.set(r[0], d);
  }
  const list = [...days.entries()].map(([day, d]) => ({key: day, label: dayShort(day), value: d.value, color: SOURCE_COLOR[d.source],
    tip: `${dayName(day)}\n${metricLabel()}: ${histNumber.format(d.value)}\n${t('ov.hist.source.' + d.source)}`}));
  const total = list.reduce((a, d) => a + d.value, 0), peak = list.reduce((a, d) => !a || d.value > a.value ? d : a, null);
  $('hist-month').textContent = monthName(HIST.picked) + (HIST.department ? ' · ' + departmentName(HIST.department) : '');
  $('hist-m-total').textContent = histNumber.format(total);
  $('hist-m-per-day').textContent = list.length ? histNumber.format(total / list.length) : '—';
  $('hist-m-peak').textContent = peak ? `${dayName(peak.key)} · ${histNumber.format(peak.value)}` : '—';
  chartPick($('c-history-days'), list, {height: 150, every: 5});
  const perDepartment = new Map();
  for (const r of inMonth) perDepartment.set(r[1], (perDepartment.get(r[1]) || 0) + r[i]);
  const rows = [...perDepartment.entries()].sort((a, b) => b[1] - a[1]);
  const monthTotal = rows.reduce((a, r) => a + r[1], 0);
  chartBars($('hist-m-departments'), rows.map(([d, v]) => ({label: departmentName(d), value: v,
    text: histNumber.format(v),
    title: monthTotal ? t('ov.hist.share', {pct: Math.round(100 * v / monthTotal) + '%'}) : ''})));
}

for (const b of document.querySelectorAll('#hist-metric button')) b.addEventListener('click', () => { HIST.metric = b.dataset.metric; render(); });
$('hist-close').addEventListener('click', () => { HIST.picked = null; render(); });
let resizeTimer; addEventListener('resize', () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => { if (HIST.rows.length) render(); }, 200); });

async function loadHistory() {
  try { setRows((await api('gold-history', {timeout: 90000})).rows); render(); report('history-gold'); }
  catch (err) { report('history-gold', err); if (!HIST.rows.length) empty($('c-history'), t('index.loadFailed')); }
}
loadHistory();
every(600000, loadHistory);
