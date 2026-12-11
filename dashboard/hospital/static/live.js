// Happening now: speed controls (/api/status, /api/simulation), events per minute (/api/event-rate),
// the newest events (/api/live-feed) and, inline, the path of one event through the pipeline (/api/event-trace).
const FEED_TYPES = ['PATIENT_REGISTERED', 'VITAL_MEASUREMENT', 'CONSULTATION_STARTED', 'LAB_RESULT', 'ADMISSION',
  'BED_ASSIGNED', 'TRANSFER', 'SURGERY_STARTED', 'SURGERY_COMPLETED', 'BED_RELEASED', 'DISCHARGE', 'OUTPATIENT_COMPLETED'];
const FEED_DEPARTMENTS = ['ICU', 'CARDIOLOGY', 'INTERNAL_MEDICINE', 'SURGERY', 'EMERGENCY'];
const STEP_ICONS = {event: ['zap', 'g'], kafka: ['layers', 't'], bronze: ['db', 't'], silver: ['spark', 't'], mongo: ['search', 't'], dashboard: ['grid', 't']};
const seen = new Set(), traces = new Map();
let simulation = null, openTrace = null, lastItems = [];

const clockTime = s => s ? new Date(s).toLocaleTimeString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh'}) : '—';
const fmt = n => n == null ? '—' : Number(n).toLocaleString(NUMBER_LOCALE);
const chipOf = (name, cls) => { const c = el('span', undefined, 'chip ' + cls); c.append(icon(name)); return c; };

function stayText(hours) {
  if (hours == null) return '';
  const days = Math.floor(hours / 24), rest = Math.round(hours - 24 * days);
  return days ? t('live.stayDays', {d: days, h: rest}) : t('live.stayHours', {h: Math.max(1, rest)});
}

// The sentence without the patient's name, which is shown as a link before it.
function sentence(e) {
  const d = e.details || {};
  const vars = {dept: departmentName(e.department) || '', bed: d.bed_id || d.to_bed_id || '', room: d.room_id || d.operating_room || '',
    specialty: term(d.specialty) || '', test: d.test_name || '', value: d.result_value, unit: d.unit || '',
    minutes: d.planned_minutes, wait: d.wait_seconds == null ? null : Math.round(d.wait_seconds / 60),
    stay: stayText(d.stay_hours), hr: d.heart_rate ?? '—', spo2: d.spo2 ?? '—'};
  let text = t('live.ev.' + e.event_type, vars);
  if (e.event_type === 'CONSULTATION_STARTED' && vars.wait != null) text += ' · ' + t('live.waited', vars);
  if (e.event_type === 'PATIENT_REGISTERED' && d.age_years != null) text += ' · ' + t('journey.age', {n: d.age_years});
  return text;
}

function traceRow(e) {
  const li = el('li', undefined, 'trace-row'), list = el('ol', undefined, 'steps-line');
  const data = traces.get(e.event_id);
  if (!data) list.append(el('li', t('journey.loading')));
  else if (data.error) list.append(el('li', data.error));
  else {
    const kafka = data.steps.find(s => s.key === 'kafka') || {};
    list.append(...data.steps.map(s => {
      const step = el('li', undefined, s.done ? '' : 'pending');
      const [name, cls] = STEP_ICONS[s.key] || ['dot', 'g'];
      step.append(chipOf(name, cls), el('strong', t('live.stepShort.' + s.key)));
      step.append(el('small', s.at ? (s.key === 'event' ? clockTime(s.at) : t('live.after', {n: fmt(s.after_seconds)}))
        : t(s.unknown ? 'live.unknown' : s.done ? 'live.done' : 'live.notYet')));
      step.title = t('live.step.' + s.key, {partition: kafka.partition, offset: fmt(kafka.offset)}) + '. ' + t('live.stepHelp.' + s.key);
      return step;
    }));
  }
  li.append(list);
  return li;
}

async function toggleTrace(e) {
  if (openTrace === e.event_id) { openTrace = null; return renderFeed(lastItems); }
  openTrace = e.event_id;
  if (!traces.has(e.event_id)) {
    renderFeed(lastItems);
    try { traces.set(e.event_id, await api('event-trace?' + new URLSearchParams({event_id: e.event_id}))); }
    catch (err) { traces.set(e.event_id, {error: err.message}); }
  }
  renderFeed(lastItems);
}

function renderFeed(items) {
  lastItems = items;
  const list = $('feed');
  if (!items.length) { list.replaceChildren(el('li', t('live.empty'), 'muted')); return; }
  const rows = [];
  for (const e of items) {
    const li = el('li', undefined, seen.has(e.event_id) || !seen.size ? '' : 'fresh');
    const [name, cls] = EVENT_LOOK[e.event_type] || ['dot', 'g'];
    const when = el('time', clockTime(e.event_time)); when.dateTime = e.event_time || '';
    const text = el('span');
    const who = el('button', e.name || e.patient_id || '—', 'who'); who.type = 'button';
    if (e.encounter_id) { who.onclick = () => timeline(e.encounter_id); who.title = t('live.journey'); } else who.disabled = true;
    text.append(who, ' ', sentence(e));
    const tag = e.is_abnormal ? el('span', t('live.abnormal'), 'tag warn') : el('span', departmentName(e.department) || '', e.department ? 'tag' : '');
    const path = el('button', undefined, 'iconbtn'); path.type = 'button'; path.append(icon('route'));
    path.title = t('live.path'); path.setAttribute('aria-label', t('live.path'));
    path.setAttribute('aria-expanded', String(openTrace === e.event_id));
    path.onclick = () => toggleTrace(e);
    li.append(chipOf(name, e.is_abnormal ? 'r' : cls), when, text, tag, path);
    rows.push(li);
    if (openTrace === e.event_id) rows.push(traceRow(e));
  }
  list.replaceChildren(...rows);
  for (const e of items) seen.add(e.event_id);
}

async function loadFeed() {
  if ($('feed-hold').checked || openTrace) return;
  try {
    const params = new URLSearchParams();
    if ($('feed-type').value) params.set('type', $('feed-type').value);
    if ($('feed-department').value) params.set('department', $('feed-department').value);
    const data = await api('live-feed?' + params);
    renderFeed(data.items);
    $('feed-note').textContent = t(data.source === 'trino' ? 'live.fromLedger' : 'live.updated', {time: clockTime(data.as_of)});
  } catch (err) { $('feed-note').textContent = err.message; }
}

async function loadNow() {
  try {
    const s = (await api('overview')).state;
    if (!s) return;
    $('m-inpatients').textContent = fmt(s.current_patients);
    $('m-icu').textContent = fmt(s.available_icu_beds ?? null);
    $('m-p95').textContent = s.latency_p95_seconds == null ? '—' : t('dash.seconds', {n: fmt(Math.round(s.latency_p95_seconds * 10) / 10)});
  } catch { /* the figures stay as they were */ }
}

async function loadRate() {
  try {
    const items = (await api('event-rate')).items;
    if (!items.length) { $('rate-note').textContent = ''; return; }
    chartSpark($('rate-chart'), items.map(i => i.events));
    const last = items.at(-1);
    $('rate-note').textContent = t('live.perMinute', {n: fmt(last.events), time: new Date(last.minute)
      .toLocaleTimeString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh', hour: '2-digit', minute: '2-digit'})});
  } catch { $('rate-note').textContent = ''; }
}

function renderControl() {
  if (!simulation) return;
  const running = simulation.enabled, speed = simulation.speed || 1;
  for (const b of document.querySelectorAll('[data-speed]')) {
    const value = Number(b.dataset.speed);
    b.setAttribute('aria-pressed', String(value === 0 ? !running : running && value === speed));
  }
  $('sim-state').className = 'pill ' + (running ? 'on' : 'off');
  $('sim-state').textContent = running ? t('live.running', {n: speed})
    : simulation.paused_at ? t('live.pausedAt', {time: clockTime(simulation.paused_at)}) : t('live.paused');
}

async function loadStatus() {
  try { simulation = (await api('status')).simulation; renderControl(); }
  catch (err) { $('sim-state').textContent = err.message; }
}

async function setSpeed(value) {
  const body = value === 0 ? {enabled: false} : {speed: value, enabled: true};
  try { simulation = await api('simulation', {method: 'POST', body: JSON.stringify(body)}); renderControl(); }
  catch (err) { $('sim-state').textContent = err.message; }
}

$('feed-type').append(...FEED_TYPES.map(k => new Option(eventName(k), k)));
$('feed-department').append(...FEED_DEPARTMENTS.map(k => new Option(departmentName(k), k)));
$('feed-filters').addEventListener('change', () => { seen.clear(); openTrace = null; loadFeed(); });
for (const b of document.querySelectorAll('[data-speed]')) b.addEventListener('click', () => setSpeed(Number(b.dataset.speed)));
const tick = () => { $('clock').textContent = new Date().toLocaleTimeString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh'}); };
tick(); setInterval(tick, 1000);
loadStatus(); loadNow(); loadFeed(); loadRate();
every(3000, () => { if (activeTab() === 'events') loadFeed(); });
every(5000, () => { loadNow(); loadRate(); });
every(5000, loadStatus);
