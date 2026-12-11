const patientForm = $('patient-filters');
let patientPage = 1;
let patientSnapshot = null;
let requestVersion = 0;
let typingTimer;

for (const key of visitStates) $('patient-status').add(new Option(stateName(key), key));
for (const [key, label] of Object.entries(DEPARTMENTS[LANG])) $('patient-department').add(new Option(label, key));

function displayVisits(rows) {
  const body = $('patient-rows');
  body.replaceChildren();
  if (!rows.length) return empty(body, t('index.noVisits'), 5);
  for (const visit of rows) {
    const tr = el('tr');
    const id = el('td', visit.full_name || visit.patient_id.replace('P-VISIT-', 'BN-'));
    if (visit.full_name) id.append(el('small', visit.patient_id.replace('P-VISIT-', 'BN-'), 'sub-id code'));
    if (visit.national_id) id.append(el('small', t('common.nationalId', {id: visit.national_id}), 'sub-id'));
    id.append(el('small', visit.encounter_id, 'sub-id code'));
    tr.append(id, el('td', departments[visit.department] || term(visit.department) || t('index.outpatientArea')));
    const state = el('td');
    state.append(el('span', stateName(visit.status), 'badge' + (visit.status === 'discharged' ? ' closed' : '')));
    const actions = el('td');
    const button = el('button', t('common.view'));
    button.onclick = () => timeline(visit.encounter_id);
    const record = el('button', t('record.open'));
    record.onclick = () => { $('record-id').value = visit.patient_id; loadRecord(); $('record').scrollIntoView(); };
    actions.append(button, ' ', record);
    tr.append(state, el('td', dateTime(visit.event_time)), actions);
    body.append(tr);
  }
}

async function loadPatients(useSnapshot = false) {
  const version = ++requestVersion;
  const params = new URLSearchParams({page: patientPage});
  if (useSnapshot && patientSnapshot) params.set('as_of', patientSnapshot);
  for (const [key, value] of new FormData(patientForm)) {
    if (value.trim()) params.set(key, value.trim());
  }
  $('previous-patients').disabled = true;
  $('next-patients').disabled = true;
  if (params.has('from') && params.has('to') && params.get('from') > params.get('to')) {
    $('patient-rows').replaceChildren();
    $('patient-count').textContent = t('index.dateOrder');
    return;
  }
  try {
    const result = await api('patients?' + params);
    if (requestVersion !== version) return;
    patientSnapshot = result.as_of;
    displayVisits(result.items);
    $('patient-count').textContent = t('index.page', {page: patientPage, n: result.items.length});
    $('previous-patients').disabled = patientPage === 1;
    $('next-patients').disabled = !result.more;
  } catch (err) {
    if (requestVersion !== version) return;
    empty($('patient-rows'), t('index.loadFailed'), 5);
    $('patient-count').textContent = err.message;
    $('previous-patients').disabled = patientPage === 1;
  }
}

function changePatientFilters(delay = 0) {
  clearTimeout(typingTimer);
  requestVersion++;
  patientPage = 1;
  patientSnapshot = null;
  $('patient-count').textContent = t('index.searching');
  $('patient-rows').replaceChildren();
  $('previous-patients').disabled = $('next-patients').disabled = true;
  typingTimer = setTimeout(loadPatients, delay);
}
// Quick filters: all visits, patients in hospital now, visits with an out-of-range lab result.
function syncQuick() {
  const status = $('patient-status').value, lab = $('patient-lab').value;
  const key = !status && !lab ? '' : status === 'inpatient' && !lab ? 'inpatient' : lab === 'abnormal' && !status ? 'abnormal' : null;
  for (const b of document.querySelectorAll('[data-quick]')) b.setAttribute('aria-pressed', String(b.dataset.quick === key));
}
for (const b of document.querySelectorAll('[data-quick]')) b.addEventListener('click', () => {
  $('patient-status').value = b.dataset.quick === 'inpatient' ? 'inpatient' : '';
  $('patient-lab').value = b.dataset.quick === 'abnormal' ? 'abnormal' : '';
  syncQuick(); changePatientFilters();
});
patientForm.addEventListener('input', e => { syncQuick(); changePatientFilters(e.target.type === 'search' ? 300 : 0); });
patientForm.addEventListener('submit', e => { e.preventDefault(); changePatientFilters(); });
patientForm.addEventListener('reset', () => setTimeout(() => { syncQuick(); changePatientFilters(); }));
$('previous-patients').onclick = () => { patientPage--; loadPatients(true); };
$('next-patients').onclick = () => { patientPage++; loadPatients(true); };
const preset = new URLSearchParams(location.search);
if (preset.get('lab')) $('patient-lab').value = preset.get('lab');
syncQuick();
loadPatients();
setInterval(() => { if (!document.hidden && patientPage === 1) loadPatients(); }, 20000);

// Patient record: every visit of one patient, live (event ledger) or batch history (/api/patient-record).
let recordRequest = 0;
const hoursFormat = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});
function recordStatus(status) {
  if (status === 'open' || status === 'handed_over') return t('record.' + status + '.status');
  return stateName(status);
}
async function loadRecord() {
  const id = $('record-id').value.trim();
  if (!id) return;
  const request = ++recordRequest;
  $('record-status').textContent = t('record.searching');
  $('record-head').replaceChildren(); $('record-rows').replaceChildren();
  try {
    const data = await api('patient-record?' + new URLSearchParams({patient_id: id}));
    if (request !== recordRequest) return;
    const head = [];
    if (data.person) {
      head.push(el('strong', data.person.full_name || data.patient_id));
      if (data.person.gender) head.push(el('span', t('record.gender', {g: data.person.gender})));
      if (data.person.birth_year) head.push(el('span', t('record.born', {y: data.person.birth_year})));
      if (data.person.national_id) head.push(el('span', t('common.nationalId', {id: data.person.national_id})));
    }
    head.push(el('span', data.patient_id, 'code muted'));
    $('record-head').replaceChildren(...head);
    if (!data.visits.length) { $('record-status').textContent = t('record.none'); return; }
    $('record-rows').replaceChildren(...data.visits.map(v => {
      const tr = el('tr');
      const hours = v.started && v.ended ? (new Date(v.ended) - new Date(v.started)) / 3600000 : null;
      const status = el('td'); status.append(el('span', recordStatus(v.status), 'badge' + (v.status === 'discharged' ? ' closed' : '')));
      const action = el('td');
      if (v.source === 'live') { const b = el('button', t('common.view')); b.onclick = () => timeline(v.encounter_id); action.append(b); }
      tr.append(el('td', v.encounter_id, 'code'), el('td', t('assistant.type.' + v.encounter_type)), el('td', departmentName(v.department) || '—'),
        el('td', dateTime(v.started)), el('td', dateTime(v.ended)), el('td', hours == null ? '—' : hoursFormat.format(hours), 'num'),
        status, el('td', t('record.source.' + v.source)), action);
      return tr;
    }));
    $('record-status').textContent = t('record.count', {n: data.visits.length});
  } catch (err) {
    if (request === recordRequest) $('record-status').textContent = err.message;
  }
}
$('record-form').addEventListener('submit', e => { e.preventDefault(); loadRecord(); });
