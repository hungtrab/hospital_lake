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
    actions.append(button);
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
patientForm.addEventListener('input', e => changePatientFilters(e.target.type === 'search' ? 300 : 0));
patientForm.addEventListener('submit', e => { e.preventDefault(); changePatientFilters(); });
patientForm.addEventListener('reset', () => changePatientFilters());
$('previous-patients').onclick = () => { patientPage--; loadPatients(true); };
$('next-patients').onclick = () => { patientPage++; loadPatients(true); };
const preset = new URLSearchParams(location.search);
if (preset.get('lab')) {
  $('patient-lab').value = preset.get('lab');
  if (preset.get('lab') === 'abnormal') {
    const h = document.querySelector('#patients h2'); if (h) h.textContent = t('labs.heading');
    const c = document.querySelector('#patients .context'); if (c) c.textContent = t('labs.lead');
  }
}
loadPatients();
setInterval(() => { if (!document.hidden && patientPage === 1) loadPatients(); }, 20000);
