// Dashboard: speed layer now (ClickHouse + live Silver), batch layer history (Gold via Trino), data path.
const numeric = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});
const number = value => value == null ? '—' : numeric.format(value);
const name = code => departments[code] || term(code);
let loading = false;

function note(id, text) { $(id).textContent = text; }
function message(text) { const box = $('dash-message'); box.hidden = !text; box.textContent = text || ''; }

function renderNow(data) {
  const state = data.state;
  $('current').textContent = number(state?.current_patients);
  $('icu').textContent = number(state?.icu_occupancy);
  $('adm5').textContent = number(state?.admissions_5m);
  $('dis5').textContent = number(state?.discharges_5m);
  $('processed').textContent = number(state?.processed_events);
  $('latency').textContent = state?.latency_p95_seconds == null ? '—' : t('dash.seconds', {n: number(state.latency_p95_seconds)});
  $('published').textContent = dateTime(state?.event_time);
  const rows = data.departments.map(row => {
    const node = el('div', undefined, 'department-row');
    node.append(el('span', name(row.department)), el('strong', t('index.patientsCount', {n: number(row.patients)})));
    return node;
  });
  if (rows.length) $('departments').replaceChildren(...rows); else empty($('departments'), t('index.noInpatients'));
  note('now-note', t('dash.asOf', {time: dateTime(state?.event_time || data.queried_at)}));
}

function renderFlow(rows) {
  const max = Math.max(1, ...rows.flatMap(row => [row.admissions, row.discharges]));
  $('flow').replaceChildren(...rows.slice(0, 7).map(row => {
    const line = el('div', undefined, 'flow-row'), pair = el('div', undefined, 'flow-pair');
    line.append(el('time', row.date.slice(8) + '/' + row.date.slice(5, 7)));
    for (const value of [row.admissions, row.discharges]) {
      const bar = el('div', undefined, 'flow-track'), fill = el('b');
      fill.style.width = (84 * value / max) + '%';
      bar.append(fill, el('span', number(value))); pair.append(bar);
    }
    line.append(pair);
    return line;
  }));
  note('history-note', t('dash.flowNote'));
}

function renderGold(data) {
  $('gold-departments').replaceChildren(...data.departments.map(row => {
    const tr = el('tr');
    tr.append(el('td', name(row.department)), el('td', number(row.admissions), 'num'), el('td', number(row.discharges), 'num'), el('td', number(row.mean_stay_days), 'num'));
    return tr;
  }));
  $('gold-labs').replaceChildren(...data.labs.map(row => {
    const tr = el('tr');
    tr.append(el('td', term(row.test)), el('td', number(row.tests), 'num'), el('td', row.abnormal_pct == null ? '—' : number(row.abnormal_pct) + '%', 'num'));
    return tr;
  }));
  const day = text => text ? text.split('-').reverse().join('/') : '—';
  const span = data.first_date ? t('dash.goldRange', {from: day(data.first_date), to: day(data.last_date)}) : '';
  note('gold-note', span);
  // Lambda serving view: batch Gold up to its last day, live Gold after it.
  note('layers-note', data.layers ? t('dash.layers') + ' ' + data.layers.map(layer => t('dash.layer', {
    source: t('dash.layer.' + layer.source), from: day(layer.first_date), to: day(layer.last_date), days: number(layer.days)})).join(' · ') : '');
}

function renderFreshness(data) {
  const now = new Date(data.now);
  $('fresh-rows').replaceChildren(...data.items.map(item => {
    const tr = el('tr');
    const next = item.next ? dateTime(item.next) + (new Date(item.next) <= now ? ' · ' + t('fresh.due') : '') : t('fresh.onDemand');
    const how = item.cadence === 'stream' ? t('fresh.stream', {n: item.seconds ?? '?'})
      : item.cadence === 'hourly' ? t('fresh.hourly', {schedule: item.schedule}) : t('fresh.manual.' + item.key);
    tr.append(el('td', t('fresh.item.' + item.key)), el('td', dateTime(item.last)), el('td', next), el('td', how));
    return tr;
  }));
  note('fresh-note', t('dash.asOf', {time: dateTime(data.now)}));
}

function renderStatus(data) {
  $('enabled').textContent = t(data.simulation.enabled ? 'dash.on' : 'dash.paused');
  $('sent').textContent = t('dash.eventsCount', {n: number(data.simulation.sent_events)});
  $('sent-at').textContent = dateTime(data.simulation.last_sent_at);
}

async function refresh() {
  if (loading || document.hidden) return;
  loading = true; $('refresh').disabled = true;
  const parts = [['overview', renderNow], ['history', renderFlow], ['gold', renderGold], ['status', renderStatus], ['freshness', renderFreshness]];
  const results = await Promise.allSettled(parts.map(([path, show]) => api(path).then(show)));
  const failed = results.filter(r => r.status === 'rejected');
  message(failed.length ? failed[0].reason.message : '');
  loading = false; $('refresh').disabled = false;
}
$('refresh').onclick = refresh;
refresh();
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
setInterval(refresh, 30000);
// The speed layer publishes every few seconds: refresh the schedule more often than the rest.
setInterval(() => { if (!document.hidden) api('freshness').then(renderFreshness).catch(() => {}); }, 10000);
