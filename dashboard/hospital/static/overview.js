// Overview: the hospital now (ClickHouse state, live Silver), bed use (/api/rooms), last 14 days (/api/history)
// and the batch history (Gold via Trino). Each panel loads on its own, so one slow source does not blank the page.
const ovNumber = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});
const num = v => v == null ? '—' : ovNumber.format(v);
const dayLabel = d => d ? d.slice(8, 10) + '/' + d.slice(5, 7) : '';
const failures = new Map();

function report(name, error) {
  if (error) failures.set(name, error.message); else failures.delete(name);
  $('notice').hidden = !failures.size;
  $('notice').textContent = [...failures.values()][0] || '';
}
async function panel(name, path, show) {
  try { show(await api(path)); report(name); } catch (err) { report(name, err); }
}

function showNow(data) {
  const s = data.state || {};
  setLive('k-current', num(s.current_patients), s.current_patients);
  setLive('k-current-sub', t('ov.arrivalsToday', {n: num(data.today.arrivals)}), data.today.arrivals);
  if (s.available_icu_beds != null) {
    setLive('k-icu', num(s.available_icu_beds), s.available_icu_beds);
    $('k-icu-sub').textContent = s.total_icu_beds ? t('live.ofBeds', {n: num(s.total_icu_beds)}) : '';
  } else {
    setLive('k-icu', num(s.icu_occupancy), s.icu_occupancy);
    $('k-icu-sub').textContent = t('index.icu');
  }
  setLive('k-adm', num(s.admissions_5m), s.admissions_5m);
  setLive('k-adm-sub', t('ov.today', {n: num(data.today.admissions)}), data.today.admissions);
  setLive('k-dis', num(s.discharges_5m), s.discharges_5m);
  setLive('k-dis-sub', t('ov.today', {n: num(data.today.discharges)}), data.today.discharges);
  $('ov-date').textContent = new Date().toLocaleDateString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh', dateStyle: 'full'});
  latest = timeMs(s.event_time || data.queried_at); showAge();
  chartDonut($('c-labs'), data.today.abnormal_labs, data.today.labs, t('ov.abnormal'));
  $('c-labs-note').textContent = t('ov.labsNote', {abnormal: num(data.today.abnormal_labs), n: num(data.today.labs)});
  const hours = data.hours || data.charts?.hours || [];
  if (hours.length) chartColumns($('c-hours'), hours.map((_, h) => h + 'h'), [
    {name: t('index.arrivals'), color: COLORS.blue, values: hours.map(h => h.arrivals)},
    {name: t('dash.admit'), color: COLORS.teal, values: hours.map(h => h.admissions)}]);
  else empty($('c-hours'), t('ov.noData'));
}

// Age of the newest event the speed layer has processed, counted every second.
let latest = NaN;
function showAge() {
  const age = Math.max(0, Math.round((Date.now() - latest) / 1000));
  $('updated').textContent = Number.isNaN(latest) ? '' : t('ov.fresh', {n: age < 60 ? age + ' s' : Math.floor(age / 60) + ' min'});
}

function showStatus(data) {
  const sim = data.simulation, pill = $('sim-pill');
  pill.textContent = sim.enabled ? t('live.running', {n: sim.speed || 1}) : t('live.paused');
  pill.className = 'pill ' + (sim.enabled ? 'on' : 'off');
}

function showBeds(data) {
  const wings = {};
  for (const r of data.rooms) {
    if (r.capacity == null) continue;
    const w = wings[r.wing] ||= {cap: 0, occ: 0};
    w.cap += r.capacity; w.occ += Math.min(r.patients.length, r.capacity);
  }
  const rows = Object.entries(wings).map(([wing, v]) => ({label: term(wing), value: v.cap ? 100 * v.occ / v.cap : 0,
    hot: v.cap && v.occ / v.cap >= 0.85, title: t('wards.summary', {occ: v.occ, cap: v.cap, free: v.cap - v.occ})}))
    .sort((a, b) => b.value - a.value);
  for (const r of rows) r.text = Math.round(r.value) + '%';
  if (rows.length) chartBars($('c-beds'), rows, 100); else empty($('c-beds'), t('wards.none'));
}

function showDays(rows) {
  const days = [...rows].reverse();
  if (!days.length) return empty($('c-days'), t('ov.noData'));
  chartLines($('c-days'), days.map(d => dayLabel(d.date)), [
    {name: t('dash.admit'), color: COLORS.teal, values: days.map(d => d.admissions)},
    {name: t('dash.discharge'), color: COLORS.amber, values: days.map(d => d.discharges), dashed: true}]);
}

function showGold(data) {
  chartBars($('g-departments'), data.departments.map(r => ({label: departmentName(r.department), value: r.admissions,
    text: num(r.admissions), title: t('ov.meanStay', {n: num(r.mean_stay_days)})})));
  for (const [i, r] of data.departments.entries()) {
    const line = $('g-departments').children[i];
    if (line && r.mean_stay_days != null) line.querySelector('b').textContent = num(r.admissions) + ' · ' + t('ov.stayDays', {n: num(r.mean_stay_days)});
  }
  chartBars($('g-labs'), data.labs.slice(0, 8).map(r => ({label: term(r.test), value: r.abnormal_pct || 0,
    text: r.abnormal_pct == null ? '—' : num(r.abnormal_pct) + '%', hot: (r.abnormal_pct || 0) >= 25,
    title: t('ov.labTests', {n: num(r.tests)})})), 100);
  $('gold-note').textContent = data.first_date ? t('dash.goldRange', {from: dateDay(data.first_date), to: dateDay(data.last_date)}) : '';
  $('layers-note').textContent = data.layers ? t('dash.layers') + ' ' + data.layers.map(layer => t('dash.layer', {
    source: t('dash.layer.' + layer.source), from: dateDay(layer.first_date), to: dateDay(layer.last_date), days: num(layer.days)})).join(' · ') : '';
}
const dateDay = text => text ? text.split('-').reverse().join('/') : '—';

function showSurgeries(data) {
  const running = data.items.filter(item => item.status === 'in_progress' || item.status === 'overdue');
  const late = running.filter(item => item.status === 'overdue').length;
  $('surgery-summary').textContent = t('index.surgerySummary', {now: running.length - late, done: data.items.length - running.length})
    + (late ? ' · ' + t('index.surgeryOverdue', {n: late}) : '');
  if (!running.length) return empty($('surgeries'), t('index.surgeryNone'));
  $('surgeries').replaceChildren(...running.slice(0, 8).map(item => {
    const row = el('div', undefined, 'list-row'), chip = el('span', undefined, 'chip ' + (item.status === 'overdue' ? 'r' : 'y'));
    chip.append(icon('cut'));
    const body = el('div');
    body.append(el('strong', (item.operating_room ? item.operating_room + ' · ' : '') + item.patient_id),
      el('small', t('ov.started', {time: dateTime(item.started)})));
    row.append(chip, body);
    if (item.status === 'overdue') row.append(el('span', t('index.surgeryLate'), 'tag warn'));
    return row;
  }));
}

function refreshFast() {
  panel('overview', 'overview', showNow);
  panel('status', 'status', showStatus);
}
function refreshSlow() {
  panel('rooms', 'rooms', showBeds);
  panel('history', 'history', showDays);
  panel('surgeries', 'surgeries', showSurgeries);
  panel('gold', 'gold', showGold);
}
refreshFast(); refreshSlow();
every(5000, refreshFast);
every(30000, refreshSlow);
setInterval(showAge, 1000);
