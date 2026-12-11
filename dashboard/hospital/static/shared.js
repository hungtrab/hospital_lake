const $ = id => document.getElementById(id);
// Kept for the scripts that index by code; names come from i18n.js. Only real
// codes resolve, so a missing department (null) still reaches each caller's fallback.
const departments = new Proxy({}, {get: (_, code) => DEPARTMENTS[LANG][code]});
const events = new Proxy({}, {get: (_, code) => EVENTS[LANG][code]});
function dateTime(s) { if (!s) return '—'; const iso=s.replace(' ','T'); return new Date(/[Z]|[+-]\d\d:\d\d$/.test(iso)?iso:iso+'Z').toLocaleString(LOCALE,{timeZone:'Asia/Ho_Chi_Minh'}); }
// Run fn every ms while the page is visible, and at once when the reader comes back to the tab.
function every(ms, fn) { const run = () => { if (!document.hidden) fn(); }; setInterval(run, ms); document.addEventListener('visibilitychange', run); }
// Parse an API time; a time without zone is UTC (Trino/ClickHouse). Returns milliseconds or NaN.
function timeMs(s) { if (!s) return NaN; const iso=String(s).replace(' ','T'); return Date.parse(/[Z]|[+-]\d\d:\d\d$/.test(iso)?iso:iso+'Z'); }
// Set a figure; when its number went up since the last refresh it flashes green, down red.
function setLive(id, text, value) {
  const node = $(id); if (!node) return;
  node.textContent = text;
  const before = node.dataset.value === undefined ? NaN : Number(node.dataset.value);
  if (value == null || Number.isNaN(Number(value))) { delete node.dataset.value; return; }
  node.dataset.value = value;
  if (Number.isNaN(before) || before === Number(value)) return;
  node.classList.remove('up', 'down'); void node.offsetWidth;
  node.classList.add(Number(value) > before ? 'up' : 'down');
}
function el(tag,text,cls) { const node=document.createElement(tag); if(text!==undefined)node.textContent=text; if(cls)node.className=cls; return node; }
async function api(path,options={}) { const response=await fetch('/api/'+path,{...options,headers:{'Content-Type':'application/json',...(options.headers||{})},signal:AbortSignal.timeout(options.timeout||35000)}); const result=await response.json(); if(!response.ok)throw new Error(serverText(result.error)||t('common.fetchFailed')); return result; }
function renderTimeline(list, rows) {
  const items = rows.map(row => {
    const item = el('li');
    const look = EVENT_LOOK[row.event_type] || ['dot', 'g'];
    const chip = el('span', undefined, 'chip ' + (row.is_abnormal ? 'r' : look[1])); chip.append(icon(look[0]));
    const body = el('div');
    body.append(el('strong', events[row.event_type] || row.event_type));
    const context = [dateTime(row.event_time), departments[row.department] || term(row.department),
      row.is_abnormal ? t('journey.abnormal') : null];
    body.append(el('span', context.filter(Boolean).join(' · ')));
    if (row.event_type === 'PATIENT_REGISTERED') {
      const patient = [row.age_years != null ? t('journey.age', {n: row.age_years}) : null, term(row.condition_group),
        row.diagnosis_code ? row.diagnosis_code + ' · ' + term(row.diagnosis_label) : null].filter(Boolean);
      if (patient.length) body.append(el('small', patient.join(' · ')));
    }
    if (row.specialty) body.append(el('small', [term(row.specialty), row.room, row.doctor, row.nurse,
      row.wait_seconds == null ? null : t('journey.wait', {n: Math.round(Number(row.wait_seconds)/60)})].filter(Boolean).join(' · ')));
    item.append(chip, body);
    return item;
  });
  list.classList.add('icon-timeline');
  list.replaceChildren(...(items.length ? items : [el('li', t('journey.empty'))]));
}
let openJourney = 0;
async function timeline(id) {
  const request = ++openJourney;
  $('journey-id').textContent = id;
  $('events').replaceChildren(el('li', t('journey.loading')));
  $('journey').showModal();
  try {
    const rows = await api('timeline?' + new URLSearchParams({encounter_id:id}));
    if (request === openJourney) renderTimeline($('events'), rows);
  } catch (err) {
    if (request === openJourney) $('events').replaceChildren(el('li',err.message));
  }
}
$('close-journey')?.addEventListener('click', () => $('journey').close());
const visitStates = ['discharged', 'inpatient', 'completed', 'consulting', 'waiting'];
const stateName = key => t('state.' + key);
function empty(node, text, columns) {
  node.replaceChildren();
  if (columns) { const tr = el('tr'); const td = el('td', text); td.colSpan = columns; tr.append(td); node.append(tr); }
  else node.append(el('p', text, 'muted'));
}

// --- icons: 24x24 line icons, drawn with currentColor --------------------------------------
const ICONS = {
  bed: '<path d="M2 4v16M2 8h18a2 2 0 0 1 2 2v10M2 17h20M6 8v9"/>',
  heart: '<path d="M19 14c1.5-1.5 3-3.2 3-5.5A5.5 5.5 0 0 0 16.5 3c-1.8 0-3 .5-4.5 2-1.5-1.5-2.7-2-4.5-2A5.5 5.5 0 0 0 2 8.5c0 2.3 1.5 4 3 5.5l7 7Z"/>',
  in: '<path d="M15 3h4a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2h-4M10 17l5-5-5-5M15 12H3"/>',
  out: '<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9"/>',
  flask: '<path d="M9 3h6M10 3v6L4.5 19a1.5 1.5 0 0 0 1.3 2h12.4a1.5 1.5 0 0 0 1.3-2L14 9V3M7 15h10"/>',
  cut: '<circle cx="6" cy="6" r="3"/><circle cx="6" cy="18" r="3"/><path d="M20 4 8.1 15.9M14.5 14.5 20 20M8.1 8.1 12 12"/>',
  home: '<path d="m3 10 9-7 9 7v10a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1Z"/>',
  steth: '<path d="M5 3v6a5 5 0 0 0 10 0V3M10 14v2a5 5 0 0 0 10 0v-2"/><circle cx="20" cy="12" r="2"/>',
  user: '<circle cx="12" cy="8" r="4"/><path d="M4 21a8 8 0 0 1 16 0"/>',
  zap: '<path d="M13 2 3 14h9l-1 8 10-12h-9z"/>',
  grid: '<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>',
  tool: '<path d="M14.7 6.3a4 4 0 0 0 5 5L22 14l-8 8-2.6-2.4a4 4 0 0 0-5-5L2 10l8-8Z"/>',
  alert: '<path d="M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0ZM12 9v4M12 17h.01"/>',
  route: '<circle cx="6" cy="19" r="3"/><circle cx="18" cy="5" r="3"/><path d="M9 19h8.5a3.5 3.5 0 0 0 0-7h-11a3.5 3.5 0 0 1 0-7H15"/>',
  pulse: '<path d="M22 12h-4l-3 9L9 3l-3 9H2"/>',
  search: '<circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/>',
  db: '<ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.7 4 3 9 3s9-1.3 9-3V5M3 12c0 1.7 4 3 9 3s9-1.3 9-3"/>',
  upload: '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4M17 8l-5-5-5 5M12 3v12"/>',
  code: '<path d="m16 18 6-6-6-6M8 6l-6 6 6 6"/>',
  edit: '<path d="M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z"/>',
  spark: '<path d="M12 3v3M12 18v3M3 12h3M18 12h3M5.6 5.6l2.1 2.1M16.3 16.3l2.1 2.1M5.6 18.4l2.1-2.1M16.3 7.7l2.1-2.1"/>',
  clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
  pause: '<path d="M8 5v14M16 5v14"/>',
  play: '<path d="m7 4 13 8-13 8Z"/>',
  prev: '<path d="M6 5v14M19 5 9 12l10 7Z"/>',
  next: '<path d="M18 5v14M5 5l10 7-10 7Z"/>',
  ff: '<path d="m4 5 8 7-8 7ZM12 5l8 7-8 7Z"/>',
  fff: '<path d="m1 6 7 6-7 6ZM8 6l7 6-7 6ZM15 6l7 6-7 6Z"/>',
  layers: '<path d="m12 2 10 5-10 5L2 7Z"/><path d="m2 17 10 5 10-5M2 12l10 5 10-5"/>',
  move: '<path d="M16 3l4 4-4 4M20 7H4M8 21l-4-4 4-4M4 17h16"/>',
  pill: '<path d="m10.5 20.5 10-10a4.95 4.95 0 1 0-7-7l-10 10a4.95 4.95 0 1 0 7 7ZM8.5 8.5l7 7"/>',
  chart: '<path d="M3 3v18h18M7 16v-4M12 16V8M17 16v-7"/>',
  external: '<path d="M15 3h6v6M10 14 21 3M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/>',
  dot: '<circle cx="12" cy="12" r="4"/>',
};
function icon(name, cls) {
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 24 24'); svg.setAttribute('aria-hidden', 'true');
  svg.setAttribute('class', 'i' + (cls ? ' ' + cls : ''));
  svg.innerHTML = ICONS[name] || ICONS.dot;
  return svg;
}
// <i data-icon="bed"></i> in markup becomes the icon.
for (const node of document.querySelectorAll('i[data-icon]')) node.replaceWith(icon(node.dataset.icon, node.className));
// Event type -> [icon, colour class]: b blue (arrivals), t teal (care), y amber (operations), g grey (leaving), r red.
const EVENT_LOOK = {PATIENT_REGISTERED: ['user', 'b'], VITAL_MEASUREMENT: ['pulse', 't'], CONSULTATION_STARTED: ['steth', 'b'],
  LAB_RESULT: ['flask', 't'], ADMISSION: ['in', 'b'], BED_ASSIGNED: ['bed', 't'], TRANSFER: ['move', 't'],
  SURGERY_STARTED: ['cut', 'y'], SURGERY_COMPLETED: ['cut', 'y'], BED_RELEASED: ['bed', 'g'], DISCHARGE: ['home', 'g'],
  OUTPATIENT_COMPLETED: ['home', 'g'], MEDICATION_ORDER: ['pill', 'y']};
const relative = new Intl.RelativeTimeFormat(LOCALE, {numeric: 'auto', style: 'short'});
function ago(value) {
  if (!value) return '—';
  const iso = String(value).replace(' ', 'T'), seconds = (new Date(/[Z]|[+-]\d\d:\d\d$/.test(iso) ? iso : iso + 'Z') - Date.now()) / 1000;
  const [n, unit] = Math.abs(seconds) < 90 ? [seconds, 'second'] : Math.abs(seconds) < 5400 ? [seconds / 60, 'minute']
    : Math.abs(seconds) < 172800 ? [seconds / 3600, 'hour'] : [seconds / 86400, 'day'];
  return relative.format(Math.round(n), unit);
}

// The Data path tab became its own page.
const toFlowPage = () => { if (location.pathname === '/tech.html' && location.hash === '#pipeline') location.replace('/flow.html'); };
toFlowPage();
addEventListener('hashchange', toFlowPage);

// --- tabs: <button role="tab" data-tab="x"> shows <section id="tab-x">; the URL hash keeps the choice ----
const tabButtons = [...document.querySelectorAll('[role=tab][data-tab]')];
function showTab(name) {
  if (!tabButtons.some(b => b.dataset.tab === name)) name = tabButtons[0].dataset.tab;
  for (const b of tabButtons) {
    const on = b.dataset.tab === name;
    b.setAttribute('aria-selected', String(on));
    $('tab-' + b.dataset.tab).hidden = !on;
  }
  document.dispatchEvent(new CustomEvent('tabchange', {detail: name}));
}
const activeTab = () => tabButtons.find(b => b.getAttribute('aria-selected') === 'true')?.dataset.tab;
if (tabButtons.length) {
  for (const b of tabButtons) b.addEventListener('click', () => { history.replaceState(null, '', '#' + b.dataset.tab); showTab(b.dataset.tab); });
  showTab(location.hash.slice(1));
  addEventListener('hashchange', () => showTab(location.hash.slice(1)));
}

// Five pages: what happens in the hospital, what happens now, how the data flows, one patient, and engineering.
const NAV = [['/', 'nav.overview', 'grid'], ['/live.html', 'nav.live', 'zap'], ['/flow.html', 'nav.flow', 'route'],
  ['/patients.html', 'nav.patients', 'user'], ['/tech.html', 'nav.tech', 'tool']];
(function buildNav() {
  const nav = document.querySelector('header nav');
  if (!nav) return;
  const here = location.pathname.replace(/\/index\.html$/, '/');
  nav.replaceChildren(...NAV.map(([href, key, name]) => {
    const a = el('a'); a.href = href;
    a.append(icon(name), el('span', t(key)));
    if (href === here) a.setAttribute('aria-current', 'page');
    return a;
  }));
  // Notification: problems seen in the last 24 hours that a person must fix (tech.html#issues).
  const link = nav.querySelector('a[href="/tech.html"]');
  if (link) api('data-issues').then(result => {
    if (!result.recent_groups) return;
    const count = el('span', String(result.recent_groups), 'nav-count');
    count.title = t('issues.navCount', {n: result.recent_groups});
    link.append(count);
  }).catch(() => {});
})();
