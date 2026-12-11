// Happening now: speed controls (/api/status, /api/simulation), the hospital right now (/api/overview),
// the newest events (/api/live-feed) and the path of one event through the pipeline (/api/event-trace).
const FEED_TYPES = ['PATIENT_REGISTERED', 'VITAL_MEASUREMENT', 'CONSULTATION_STARTED', 'LAB_RESULT', 'ADMISSION',
  'BED_ASSIGNED', 'TRANSFER', 'SURGERY_STARTED', 'SURGERY_COMPLETED', 'BED_RELEASED', 'DISCHARGE', 'OUTPATIENT_COMPLETED'];
const FEED_DEPARTMENTS = ['ICU', 'CARDIOLOGY', 'INTERNAL_MEDICINE', 'SURGERY', 'EMERGENCY'];
const seen = new Set();
let simulation = null;

const clockTime = s => s ? new Date(s).toLocaleTimeString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh'}) : '—';
const fmt = n => n == null ? '—' : Number(n).toLocaleString(NUMBER_LOCALE);

function stayText(hours) {
  if (hours == null) return '';
  const days = Math.floor(hours / 24), rest = Math.round(hours - 24 * days);
  return days ? t('live.stayDays', {d: days, h: rest}) : t('live.stayHours', {h: Math.max(1, rest)});
}

function sentence(e) {
  const d = e.details || {}, who = e.name || e.patient_id || '—';
  const dept = departmentName(e.department) || '';
  const vars = {who, dept, bed: d.bed_id || d.to_bed_id || '', room: d.room_id || d.operating_room || '',
    specialty: term(d.specialty) || '', test: d.test_name || '', value: d.result_value, unit: d.unit || '',
    minutes: d.planned_minutes, wait: d.wait_seconds == null ? null : Math.round(d.wait_seconds / 60),
    stay: stayText(d.stay_hours), hr: d.heart_rate, spo2: d.spo2};
  let text = t('live.ev.' + e.event_type, vars);
  if (e.event_type === 'CONSULTATION_STARTED' && vars.wait != null) text += ' ' + t('live.waited', vars);
  if (e.event_type === 'PATIENT_REGISTERED' && d.age_years != null) text += ' · ' + t('journey.age', {n: d.age_years});
  if (e.event_type === 'LAB_RESULT' && e.is_abnormal) text += ' · ' + t('live.abnormal');
  return text;
}

function renderFeed(items) {
  const list = $('feed');
  if (!items.length) { list.replaceChildren(el('li', t('live.empty'), 'muted')); return; }
  list.replaceChildren(...items.map(e => {
    const li = el('li', undefined, seen.has(e.event_id) || !seen.size ? '' : 'fresh');
    if (e.is_abnormal) li.classList.add('warn');
    const when = el('time', clockTime(e.event_time)); when.dateTime = e.event_time || '';
    const text = el('span', sentence(e));
    const actions = el('span', undefined, 'feed-actions');
    const path = el('button', t('live.path')); path.type = 'button'; path.className = 'secondary';
    path.onclick = () => showTrace(e);
    actions.append(path);
    if (e.encounter_id) {
      const story = el('button', t('live.journey')); story.type = 'button'; story.className = 'secondary';
      story.onclick = () => timeline(e.encounter_id);
      actions.append(story);
    }
    li.append(when, text, actions);
    return li;
  }));
  for (const e of items) seen.add(e.event_id);
}

async function loadFeed() {
  if ($('feed-hold').checked) return;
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
    $('m-icu').textContent = fmt(s.available_icu_beds);
    $('m-icu-total').textContent = s.total_icu_beds ? t('live.ofBeds', {n: fmt(s.total_icu_beds)}) : '';
    $('m-adm').textContent = fmt(s.admissions_5m);
    $('m-dis').textContent = fmt(s.discharges_5m);
    $('m-asof').textContent = t('live.asOf', {time: clockTime(String(s.event_time).replace(' ', 'T') + (/[Z+]/.test(String(s.event_time).slice(10)) ? '' : 'Z'))});
  } catch (err) { $('m-asof').textContent = err.message; }
}

function renderControl() {
  if (!simulation) return;
  const running = simulation.enabled, speed = simulation.speed || 1;
  for (const b of document.querySelectorAll('[data-speed]')) {
    const value = Number(b.dataset.speed);
    b.setAttribute('aria-pressed', String(value === 0 ? !running : running && value === speed));
  }
  $('sim-state').textContent = running ? t('live.running', {n: speed})
    : simulation.paused_at ? t('live.pausedAt', {time: dateTime(simulation.paused_at)}) : t('live.paused');
}

async function loadStatus() {
  try { simulation = (await api('status')).simulation; renderControl(); }
  catch (err) { $('sim-state').textContent = err.message; }
}

async function setSpeed(value) {
  const body = value === 0 ? {enabled: false} : {speed: value, enabled: true};
  try {
    simulation = await api('simulation', {method: 'POST', body: JSON.stringify(body)});
    renderControl();
  } catch (err) { $('sim-state').textContent = err.message; }
}

async function showTrace(e) {
  $('trace-event').textContent = clockTime(e.event_time) + ' · ' + sentence(e);
  $('trace-steps').replaceChildren(el('li', t('journey.loading')));
  $('trace').showModal();
  try {
    const data = await api('event-trace?' + new URLSearchParams({event_id: e.event_id}));
    const kafka = data.steps.find(s => s.key === 'kafka') || {};
    $('trace-steps').replaceChildren(...data.steps.map(s => {
      const li = el('li', undefined, s.done ? '' : 'pending');
      li.append(el('strong', t('live.step.' + s.key, {partition: kafka.partition, offset: fmt(kafka.offset)})));
      const when = s.at ? clockTime(s.at) + (s.after_seconds ? ' · ' + t('live.after', {n: fmt(s.after_seconds)}) : '')
        : t(s.unknown ? 'live.unknown' : s.done ? 'live.done' : 'live.notYet');
      li.append(el('span', when));
      li.append(el('small', t('live.stepHelp.' + s.key)));
      return li;
    }));
  } catch (err) { $('trace-steps').replaceChildren(el('li', err.message)); }
}

$('close-trace').addEventListener('click', () => $('trace').close());
$('feed-type').append(...FEED_TYPES.map(k => new Option(eventName(k), k)));
$('feed-department').append(...FEED_DEPARTMENTS.map(k => new Option(departmentName(k), k)));
$('feed-filters').addEventListener('change', () => { seen.clear(); loadFeed(); });
for (const b of document.querySelectorAll('[data-speed]')) b.addEventListener('click', () => setSpeed(Number(b.dataset.speed)));
setInterval(() => { $('clock').textContent = new Date().toLocaleString(LOCALE, {timeZone: 'Asia/Ho_Chi_Minh'}); }, 1000);
loadStatus(); loadNow(); loadFeed();
setInterval(() => { if (!document.hidden) loadFeed(); }, 3000);
setInterval(() => { if (!document.hidden) loadNow(); }, 10000);
setInterval(() => { if (!document.hidden) loadStatus(); }, 5000);
