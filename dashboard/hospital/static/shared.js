const $ = id => document.getElementById(id);
// Kept for the scripts that index by code; names come from i18n.js. Only real
// codes resolve, so a missing department (null) still reaches each caller's fallback.
const departments = new Proxy({}, {get: (_, code) => DEPARTMENTS[LANG][code]});
const events = new Proxy({}, {get: (_, code) => EVENTS[LANG][code]});
function dateTime(s) { if (!s) return '—'; const iso=s.replace(' ','T'); return new Date(/[Z]|[+-]\d\d:\d\d$/.test(iso)?iso:iso+'Z').toLocaleString(LOCALE,{timeZone:'Asia/Ho_Chi_Minh'}); }
function el(tag,text,cls) { const node=document.createElement(tag); if(text!==undefined)node.textContent=text; if(cls)node.className=cls; return node; }
async function api(path,options={}) { const response=await fetch('/api/'+path,{...options,headers:{'Content-Type':'application/json',...(options.headers||{})},signal:AbortSignal.timeout(options.timeout||35000)}); const result=await response.json(); if(!response.ok)throw new Error(serverText(result.error)||t('common.fetchFailed')); return result; }
function renderTimeline(list, rows) {
  const items = rows.map(row => {
    const item = el('li');
    item.append(el('strong', events[row.event_type] || row.event_type));
    const context = [dateTime(row.event_time), departments[row.department] || term(row.department),
      row.is_abnormal ? t('journey.abnormal') : null];
    item.append(el('span', context.filter(Boolean).join(' · ')));
    if (row.event_type === 'PATIENT_REGISTERED') {
      const patient = [row.age_years != null ? t('journey.age', {n: row.age_years}) : null, term(row.condition_group),
        row.diagnosis_code ? row.diagnosis_code + ' · ' + term(row.diagnosis_label) : null].filter(Boolean);
      if (patient.length) item.append(el('small', patient.join(' · ')));
    }
    if (row.specialty) item.append(el('small', [term(row.specialty), row.room, row.doctor, row.nurse,
      row.wait_seconds == null ? null : t('journey.wait', {n: Math.round(Number(row.wait_seconds)/60)})].filter(Boolean).join(' · ')));
    return item;
  });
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

// Two areas: what hospital staff use every day, and the engineering views of the pipeline.
const NAV = [
  ['nav.clinical', [['/', 'nav.overview'], ['/live.html', 'nav.live'], ['/wards.html', 'nav.wards'], ['/patients.html', 'nav.patients'],
    ['/manual.html', 'nav.manual'], ['/patients.html?lab=abnormal', 'nav.labAlerts'], ['/assistant.html', 'nav.assistant']]],
  ['nav.engineering', [['/dashboard.html', 'nav.dashboard'], ['/batch.html', 'nav.batch'],
    ['/streaming.html', 'nav.streaming'], ['/sql.html', 'nav.sql'], ['/issues.html', 'nav.issues']]],
];
(function buildNav() {
  const nav = document.querySelector('header nav');
  if (!nav) return;
  const here = location.pathname.replace(/\/index\.html$/, '/') + (location.search.includes('lab=abnormal') ? '?lab=abnormal' : '');
  nav.replaceChildren(...NAV.map(([group, links]) => {
    const box = el('div', undefined, 'nav-group');
    box.append(el('span', t(group), 'nav-label'));
    for (const [href, key] of links) {
      const a = el('a', t(key)); a.href = href;
      if (href === here) a.setAttribute('aria-current', 'page');
      box.append(a);
    }
    return box;
  }));
  // Notification: problems seen in the last 24 hours that a person must fix (issues.html).
  const link = nav.querySelector('a[href="/issues.html"]');
  if (link) api('data-issues').then(result => {
    if (!result.recent_groups) return;
    const count = el('span', String(result.recent_groups), 'nav-count');
    count.title = t('issues.navCount', {n: result.recent_groups});
    link.append(' ', count);
  }).catch(() => {});
})();
