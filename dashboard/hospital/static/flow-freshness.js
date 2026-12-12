// Data path: each stage of the pipeline with how fresh it is (/api/status, /api/overview, /api/freshness),
// then the update schedule of every serving table.
const techNumber = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});
const ageSeconds = value => {
  if (!value) return null;
  const iso = String(value).replace(' ', 'T');
  return (Date.now() - new Date(/[Z]|[+-]\d\d:\d\d$/.test(iso) ? iso : iso + 'Z').getTime()) / 1000;
};

function node(name, title, state, cls, detail) {
  const box = el('div', undefined, 'node'), head = el('b');
  head.append(icon(name), title);
  box.append(head, el('small', state, 'state ' + cls));
  if (detail) box.append(el('small', detail));
  return box;
}
// Fresh within `limit` seconds: green; within 3x: amber; older or never: red.
const freshness = (iso, limit) => { const a = ageSeconds(iso); return a == null ? 'bad' : a <= limit ? 'ok' : a <= 3 * limit ? 'old' : 'bad'; };

function renderFlow(status, state, fresh) {
  const sim = status?.simulation, item = key => fresh?.items.find(i => i.key === key) || {};
  const speed = item('speed'), live = item('live_gold'), batch = item('batch_gold');
  const nodes = [
    node('zap', t('tech.node.sim'), sim ? (sim.enabled ? t('live.running', {n: sim.speed || 1}) : t('live.paused')) : '—',
      sim?.enabled ? 'ok' : 'old', sim ? t('dash.eventsCount', {n: techNumber.format(sim.sent_events)}) : ''),
    node('layers', 'Kafka', t('tech.lastSend', {time: ago(sim?.last_sent_at)}), freshness(sim?.last_sent_at, 60), t('tech.kafkaNote')),
    node('spark', 'Spark Streaming', state ? t('tech.batchEvents', {n: techNumber.format(state.processed_events)}) : '—',
      freshness(state?.event_time, 60), state?.latency_p95_seconds == null ? '' : t('tech.p95', {n: techNumber.format(state.latency_p95_seconds)})),
    node('grid', 'ClickHouse', t('tech.updated', {time: ago(speed.last)}), freshness(speed.last, 60), t('tech.clickhouseNote')),
    node('layers', t('tech.node.liveGold'), t('tech.updated', {time: ago(live.last)}), freshness(live.last, 3900), t('tech.hourly')),
    node('db', t('tech.node.batchGold'), t('tech.updated', {time: ago(batch.last)}),
      batch.cadence === 'nightly' ? freshness(batch.last, 90000) : batch.last ? 'ok' : 'bad',
      t(batch.cadence === 'nightly' ? 'tech.nightly' : 'tech.onDemand')),
  ];
  const parts = [];
  nodes.forEach((n, i) => { if (i) parts.push(el('span', '→', 'arrow')); parts.push(n); });
  $('flow-nodes').replaceChildren(...parts);
  $('flow-note').textContent = t('dash.asOf', {time: dateTime(fresh?.now || new Date().toISOString())});
}

function renderFreshness(data) {
  const now = new Date(data.now);
  $('fresh-rows').replaceChildren(...data.items.map(item => {
    const tr = el('tr');
    const next = item.next ? dateTime(item.next) + (new Date(item.next) <= now ? ' · ' + t('fresh.due') : '') : t('fresh.onDemand');
    const how = item.cadence === 'stream' ? t('fresh.stream', {n: item.seconds ?? '?'})
      : item.cadence === 'hourly' ? t('fresh.hourly', {schedule: item.schedule})
      : item.cadence === 'nightly' ? t('fresh.nightly', {schedule: item.schedule}) : t('fresh.manual.' + item.key);
    tr.append(el('td', t('fresh.item.' + item.key)), el('td', dateTime(item.last)), el('td', next), el('td', how));
    return tr;
  }));
  $('fresh-note').textContent = t('dash.asOf', {time: dateTime(data.now)});
}

async function loadPipeline() {
  const [status, overview, fresh] = await Promise.allSettled(['status', 'overview', 'freshness'].map(p => api(p)));
  const value = r => r.status === 'fulfilled' ? r.value : null;
  renderFlow(value(status), value(overview)?.state, value(fresh));
  if (value(fresh)) renderFreshness(value(fresh));
  else $('fresh-rows').replaceChildren(el('tr', fresh.reason.message));
}
loadPipeline();
every(10000, loadPipeline);
