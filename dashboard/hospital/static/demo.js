// Manual entry, Batch import, Streaming and SQL pages, backed by /api/demo/* and the existing manual/simulation APIs.
const say = text => { const box = $('demo-message'); box.hidden = !text; box.textContent = text || ''; };
const post = (path, body, timeout) => api(path, {method: 'POST', body: JSON.stringify(body), timeout});
const bytes = n => n >= 1e9 ? (n / 1e9).toFixed(2) + ' GB' : n >= 1e6 ? (n / 1e6).toFixed(1) + ' MB' : (n / 1e3).toFixed(0) + ' kB';
const count = n => Number(n).toLocaleString(NUMBER_LOCALE);

function table(result) {
  const wrap = el('table'), head = el('tr'), body = el('tbody');
  for (const c of result.columns) head.append(el('th', c));
  const thead = el('thead'); thead.append(head);
  for (const row of result.rows) {
    const tr = el('tr');
    for (const v of row) tr.append(el('td', v === null ? 'NULL' : typeof v === 'object' ? JSON.stringify(v) : String(v)));
    body.append(tr);
  }
  wrap.append(thead, body);
  return wrap;
}

// --- 1. patient flow -------------------------------------------------------------
let stay = null, flowTimer = null;
async function loadFlowOptions() {
  const data = await api('manual');
  $('flow-ward').replaceChildren(...data.departments.map(d => new Option(departmentName(d), d)));
  for (const g of data.condition_groups) $('flow-condition').add(new Option(term(g), g));
  return data;
}
if ($('flow-example')) $('flow-example').onclick = () => {
  $('flow-code').value = 'DEMO-' + String(Date.now()).slice(-5);
  $('flow-age').value = 67;
  const options = [...$('flow-condition').options].map(o => o.value).filter(Boolean);
  if (options.length) $('flow-condition').value = options[0];
  if ([...$('flow-ward').options].some(o => o.value === 'INTERNAL_MEDICINE')) $('flow-ward').value = 'INTERNAL_MEDICINE';
};
function flowButtons() {
  $('step-admit').disabled = !!stay;
  $('step-transfer').disabled = !stay || stay.department === 'ICU' || !stay.bed_id;
  $('step-discharge').disabled = !stay || !stay.bed_id;
  // An admission or transfer entered by mistake can be reversed for 10 minutes (server checks).
  if ($('step-undo')) $('step-undo').disabled = !stay || !stay.bed_id || Date.now() - new Date(stay.updated_at) > 600000;
  $('flow-state').textContent = stay ? [stay.full_name, stay.patient_id, departmentName(stay.department), stay.bed_id || t('manual.discharged')].filter(Boolean).join(' · ') : '';
}
let journeyBusy = false;
async function refreshJourney() {
  // One request at a time: a slow lakehouse must not pile up queries.
  if (!stay || journeyBusy) return;
  journeyBusy = true;
  try {
    const rows = await api('timeline?' + new URLSearchParams({encounter_id: stay.encounter_id}));
    renderTimeline($('flow-events'), rows);
    if (!stay.bed_id && rows.some(r => r.event_type === 'DISCHARGE')) clearInterval(flowTimer);  // journey complete
  } catch (err) { say(err.message); }
  finally { journeyBusy = false; }
}
async function step(body) {
  try {
    stay = await post('manual', {request_id: crypto.randomUUID(), ...body});
    flowButtons(); say(t('demo.sent'));
    clearInterval(flowTimer); flowTimer = setInterval(refreshJourney, 15000); refreshJourney();
  } catch (err) { say(err.message); }
}
if ($('step-admit')) $('step-admit').onclick = () => {
  if (!$('flow-form').reportValidity()) return;
  const body = {action: 'admit', code: $('flow-code').value.trim(), department: $('flow-ward').value};
  if ($('flow-age').value) body.age_years = Number($('flow-age').value);
  if ($('flow-condition').value) body.condition_group = $('flow-condition').value;
  step(body);
};
if ($('step-transfer')) $('step-transfer').onclick = () => step({action: 'transfer', encounter_id: stay.encounter_id, revision: stay.revision, department: 'ICU'});
if ($('step-undo')) $('step-undo').onclick = () => step({action: 'undo', encounter_id: stay.encounter_id, revision: stay.revision});
if ($('step-discharge')) $('step-discharge').onclick = () => step({action: 'discharge', encounter_id: stay.encounter_id, revision: stay.revision});

// --- 2. batch ----------------------------------------------------------------------
if ($('batch-run')) $('batch-run').onclick = async () => {
  const button = $('batch-run'); button.disabled = true; say(t('demo.batchRunning'));
  try {
    const r = await post('demo/batch', {}, 160000);
    const box = $('batch-result'); box.replaceChildren();
    box.append(el('p', t('demo.batchDone', {id: r.batch_id, n: count(r.total_rows), s: r.seconds}), 'kpi-line'));
    const rows = el('ul'); for (const [k, v] of Object.entries(r.rows)) rows.append(el('li', `bronze.${k}_raw: ${count(v)}`));
    const checks = el('ul'); for (const q of r.quality) checks.append(el('li', `${q.rule}: ${count(q.rows)}`));
    box.append(el('h3', t('demo.batchRows')), rows, el('h3', t('demo.batchQuality')), checks, el('h3', t('demo.batchSample')), table(r.sample));
    say(''); if ($('storage-rows')) loadStorage();
  } catch (err) { say(err.message); }
  button.disabled = false;
};

// --- 3. storage ------------------------------------------------------------------------
async function loadStorage() {
  say(t('demo.loading'));
  try {
    const s = await api('demo/storage');
    $('storage-total').textContent = t('demo.storageTotal', {size: bytes(s.total_bytes), n: s.iceberg.length});
    $('storage-rows').replaceChildren(...s.iceberg.map(r => {
      const tr = el('tr'), name = `${r.layer}.${r.table}`, button = el('button', t('common.view'), 'secondary');
      button.onclick = () => preview(name);
      const action = el('td'); action.append(button);
      tr.append(el('td', name, 'code'), el('td', count(r.rows), 'num'), el('td', count(r.files), 'num'), el('td', bytes(r.bytes), 'num'), action);
      return tr;
    }));
    $('clickhouse-rows').replaceChildren(...(s.clickhouse || []).map(r => {
      const tr = el('tr'); tr.append(el('td', r.table, 'code'), el('td', count(r.rows), 'num'), el('td', bytes(r.bytes), 'num')); return tr;
    }));
    if ($('mongo-rows')) $('mongo-rows').replaceChildren(...(s.mongodb || []).map(r => {
      const tr = el('tr'); tr.append(el('td', r.collection, 'code'), el('td', count(r.documents), 'num'), el('td', bytes(r.bytes), 'num'), el('td', count(r.indexes), 'num')); return tr;
    }));
    say('');
  } catch (err) { say(err.message); }
}
async function preview(name) {
  const box = $('preview'); box.replaceChildren(el('p', t('demo.loading')));
  try { const r = await api('demo/preview?' + new URLSearchParams({table: name})); const wrap = el('div', undefined, 'table-wrap'); wrap.append(table(r)); box.replaceChildren(el('h3', name), wrap); }
  catch (err) { box.replaceChildren(el('p', err.message)); }
}
if ($('storage-reload')) $('storage-reload').onclick = loadStorage;

// --- 4. stream ---------------------------------------------------------------------------
async function loadStream() {
  try {
    const s = (await api('status')).simulation;
    const facts = [[t('demo.generator'), s.enabled ? t('dash.on') : t('dash.paused')], [t('demo.sentEvents'), count(s.sent_events)],
                   [t('demo.lastSent'), dateTime(s.last_sent_at)]];
    $('stream-status').replaceChildren(...facts.flatMap(([k, v]) => [el('dt', k), el('dd', v)]));
  } catch (err) { say(err.message); }
}
if ($('stream-start')) $('stream-start').onclick = async () => { try { await post('simulation', {enabled: true}); say(t('demo.streamStarted')); loadStream(); } catch (err) { say(err.message); } };
if ($('stream-pause')) $('stream-pause').onclick = async () => { try { await post('simulation', {enabled: false}); say(t('demo.streamPaused')); loadStream(); } catch (err) { say(err.message); } };
if ($('stream-flush')) $('stream-flush').onclick = async () => {
  if (!window.confirm(t('demo.flushConfirm'))) return;
  try { const r = await post('demo/flush', {}); say(t('demo.flushed', {n: r.discharged_manual_stays})); loadStream(); }
  catch (err) { say(err.message); }
};

// --- 5. SQL ---------------------------------------------------------------------------------
const EXAMPLES = {
  trino: [
    ['Admissions per department (Gold)', 'SELECT department, sum(admissions) AS admissions, round(sum(avg_length_of_stay_hours * discharges) / sum(CASE WHEN avg_length_of_stay_hours IS NOT NULL THEN discharges END) / 24, 1) AS mean_stay_days\nFROM lakehouse.gold.department_daily_metrics GROUP BY department ORDER BY admissions DESC'],
    ['Quarantine reasons (Silver)', 'SELECT entity, reason, count(*) AS rows\nFROM lakehouse.silver.quarantine CROSS JOIN UNNEST(reason_codes) AS r(reason)\nGROUP BY entity, reason ORDER BY rows DESC'],
    ['Rows per Bronze batch', 'SELECT _batch_id, count(*) AS patients\nFROM lakehouse.bronze.patients_raw GROUP BY _batch_id ORDER BY patients DESC'],
    ['Live events today', "SELECT event_type, count(*) AS events\nFROM lakehouse.silver.realtime_events\nWHERE event_time > current_timestamp - INTERVAL '1' DAY GROUP BY event_type ORDER BY events DESC"],
  ],
  clickhouse: [
    ['Current hospital state', 'SELECT * FROM hospital.realtime_hospital_state'],
    ['Department load now', 'SELECT * FROM hospital.realtime_department_metrics'],
    ['Table sizes', "SELECT name, total_rows, formatReadableSize(total_bytes) AS size FROM system.tables WHERE database = 'hospital'"],
  ],
  mongodb: [
    ["Events per type", "[{\"$group\": {\"_id\": \"$event_type\", \"events\": {\"$sum\": 1}}}, {\"$sort\": {\"events\": -1}}]"],
    ["Admissions per department", "[{\"$match\": {\"event_type\": \"ADMISSION\"}}, {\"$group\": {\"_id\": \"$department\", \"admissions\": {\"$sum\": 1}}}, {\"$sort\": {\"admissions\": -1}}]"],
    ["Abnormal labs per test", "[{\"$match\": {\"event_type\": \"LAB_RESULT\", \"is_abnormal\": true}}, {\"$group\": {\"_id\": \"$payload.test_name\", \"abnormal\": {\"$sum\": 1}}}, {\"$sort\": {\"abnormal\": -1}}]"],
    ["Latest 20 events", "[{\"$sort\": {\"event_time\": -1}}, {\"$limit\": 20}, {\"$project\": {\"payload\": 0, \"kafka\": 0}}]"],
    ["Latest admission", "[{\"$match\": {\"event_type\": \"ADMISSION\"}}, {\"$sort\": {\"event_time\": -1}}, {\"$limit\": 1}, {\"$project\": {\"_id\": 0, \"encounter_id\": 1, \"patient_id\": 1, \"department\": 1, \"event_time\": 1}}]"],
  ],
};
function fillExamples() {
  const engine = $('sql-engine').value;
  $('sql-example').replaceChildren(...EXAMPLES[engine].map(([label], i) => new Option(label, i)));
  $('sql-text').value = EXAMPLES[engine][0][1];
}
if ($('sql-engine')) $('sql-engine').onchange = fillExamples;
if ($('sql-example')) $('sql-example').onchange = () => { $('sql-text').value = EXAMPLES[$('sql-engine').value][$('sql-example').value][1]; };
if ($('sql-form')) $('sql-form').onsubmit = async event => {
  event.preventDefault(); $('sql-meta').textContent = t('demo.loading');
  try {
    const r = await post('demo/sql', {engine: $('sql-engine').value, sql: $('sql-text').value});
    $('sql-result').replaceChildren(table(r));
    $('sql-meta').textContent = t('demo.sqlMeta', {n: count(r.rows.length), s: r.seconds}) + (r.truncated ? ' · ' + t('demo.truncated') : '');
  } catch (err) { $('sql-meta').textContent = ''; $('sql-result').replaceChildren(el('p', err.message)); }
};

// --- 6. Prometheus ------------------------------------------------------------------------
const METRIC_LABELS = {kafka_lag: 'demo.mLag', rows_per_second: 'demo.mRows', batch_seconds: 'demo.mBatch', duplicates: 'demo.mDup', late_events: 'demo.mLate', stream_up: 'demo.mUp'};
function sparkline(points) {
  const ns = 'http://www.w3.org/2000/svg', svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 120 32'); svg.setAttribute('class', 'spark');
  if (points.length > 1) {
    const ys = points.map(p => p[1]), lo = Math.min(...ys), hi = Math.max(...ys) || 1, x0 = points[0][0], x1 = points.at(-1)[0];
    const path = document.createElementNS(ns, 'polyline');
    path.setAttribute('points', points.map(([x, y]) => `${((x - x0) / (x1 - x0 || 1) * 118 + 1).toFixed(1)},${(31 - (y - lo) / (hi - lo || 1) * 30).toFixed(1)}`).join(' '));
    svg.append(path);
  }
  return svg;
}
async function loadMetrics() {
  say(t('demo.loading'));
  try {
    const m = await api('demo/metrics');
    $('metrics-grid').replaceChildren(...Object.entries(m.series).map(([key, points]) => {
      const card = el('article', undefined, 'metric');
      const last = points && points.length ? points.at(-1)[1] : null;
      card.append(el('h3', t(METRIC_LABELS[key])), el('strong', last === null ? t('demo.noData') : Number(last.toFixed(2)).toLocaleString(NUMBER_LOCALE)));
      if (points && points.length) card.append(sparkline(points));
      card.title = m.queries[key];  // PromQL on hover
      return card;
    }));
    say(m.prometheus ? '' : t('demo.noPrometheus'));
  } catch (err) { say(err.message); }
}
if ($('metrics-reload')) $('metrics-reload').onclick = loadMetrics;


// --- start the sections present on this page ---------------------------------------------
if ($('flow-form')) { loadFlowOptions().catch(err => say(err.message)); flowButtons(); }
if ($('storage-rows')) loadStorage();
if ($('stream-status')) { loadStream(); setInterval(() => { if (!document.hidden) loadStream(); }, 10000); }
if ($('metrics-grid')) loadMetrics();
if ($('sql-form')) fillExamples();
