// Long-stay assistant: scores an admission with the MLP exported by spark/ml/los_mlp.py (/api/assistant/*).
const percent = new Intl.NumberFormat(NUMBER_LOCALE, {style: 'percent', maximumFractionDigits: 0});
const decimal = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 3});
// Visit type → departments it can be admitted to (generators/batch_generator profiles).
const VISIT_DEPARTMENTS = {emergency: ['EMERGENCY'], icu: ['ICU'], inpatient: ['CARDIOLOGY', 'INTERNAL_MEDICINE', 'SURGERY']};
const VITALS = [['heart_rate', 1, 300, 1], ['spo2', 0, 100, 0.1], ['systolic_bp', 1, 300, 1], ['diastolic_bp', 1, 200, 1], ['temperature', 25, 45, 0.1]];
const LABS = [['lab_GLU', 'Glucose', 'mg/dL'], ['lab_HGB', 'Hemoglobin', 'g/dL'], ['lab_WBC', 'White Blood Cell Count', '10^9/L'],
  ['lab_NA', 'Sodium', 'mmol/L'], ['lab_K', 'Potassium', 'mmol/L'], ['lab_CREA', 'Creatinine', 'mg/dL'], ['lab_LACT', 'Lactate', 'mmol/L']];
const EXAMPLE = {encounter_type: 'inpatient', department: 'CARDIOLOGY', gender: 'F', age: 67, heart_rate: 96, spo2: 94,
  systolic_bp: 150, diastolic_bp: 90, temperature: 37.8, lab_GLU: 160, lab_CREA: 1.6};
const number = value => new Intl.NumberFormat(NUMBER_LOCALE).format(value);
const genderName = code => ('assistant.gender.' + code) in STRINGS.en ? t('assistant.gender.' + code) : code;

function numberField(box, name, label, min, max, step) {
  const field = el('label'), input = el('input');
  Object.assign(input, {name, type: 'number', min, max, step});
  field.append(el('span', label), input); box.append(field);
}
for (const [name, min, max, step] of VITALS) numberField($('a-vitals'), name, t('assistant.' + name), min, max, step);
for (const [name, test, unit] of LABS) numberField($('a-labs'), name, `${term(test)} (${unit})`, 0, 2000, 'any');
for (const type of Object.keys(VISIT_DEPARTMENTS)) $('a-type').add(new Option(t('assistant.type.' + type), type));
function fillDepartments() {
  const keep = $('a-department').value;
  $('a-department').replaceChildren(...VISIT_DEPARTMENTS[$('a-type').value].map(code => new Option(departmentName(code), code)));
  if ([...$('a-department').options].some(o => o.value === keep)) $('a-department').value = keep;
}
$('a-type').onchange = fillDepartments;
fillDepartments();

function message(text) { const box = $('assistant-message'); box.hidden = !text; box.textContent = text || ''; }

function showModel(data) {
  for (const code of data.genders) if (code !== 'UNKNOWN') $('a-gender').add(new Option(genderName(code), code));
  $('model-metrics').replaceChildren(...[['mlp', t('assistant.mlp')], ['baseline', t('assistant.baseline')]].map(([key, label]) => {
    const row = el('tr'), m = data.metrics[key];
    row.append(el('th', label), el('td', decimal.format(m.auc), 'num'), el('td', percent.format(m.accuracy), 'num'), el('td', decimal.format(m.brier), 'num'));
    return row;
  }));
  const better = data.metrics.mlp.auc > data.metrics.baseline.auc && data.metrics.mlp.brier < data.metrics.baseline.brier;
  $('model-note').textContent = [
    t('assistant.trained', {time: dateTime(data.trained_at), train: number(data.train_rows), test: number(data.test_rows), layers: data.layers.join('–')}),
    t(better ? 'assistant.mlpBetter' : 'assistant.mlpNotBetter'), t('assistant.why')].join(' ');
}
function showResult(result) {
  const box = el('div', undefined, 'estimate');
  box.append(el('p', t('assistant.result', {hours: result.long_stay_hours}), 'muted small'));
  box.append(el('strong', percent.format(result.probability), 'estimate-value'));
  const bar = el('div', undefined, 'bar'), fill = el('i');
  fill.style.width = (100 * result.probability) + '%'; bar.append(fill); box.append(bar);
  box.append(el('p', t('assistant.baselineLine', {rate: percent.format(result.baseline)})));
  if (result.imputed.length) box.append(el('p', t('assistant.imputed', {n: result.imputed.length}), 'muted small'));
  box.append(el('p', t('assistant.disclaimer'), 'muted small'));
  $('assistant-result').replaceChildren(box);
}

$('assistant-form').addEventListener('submit', async event => {
  event.preventDefault();
  const params = new URLSearchParams();
  for (const [key, value] of new FormData($('assistant-form'))) if (String(value).trim()) params.set(key, String(value).trim());
  message('');
  try { showResult(await api('assistant/predict?' + params)); }
  catch (err) { message(err.message); }
});
$('a-example').onclick = () => {
  const form = $('assistant-form');
  form.reset();
  $('a-type').value = EXAMPLE.encounter_type; fillDepartments();
  for (const [key, value] of Object.entries(EXAMPLE)) if (form.elements[key]) form.elements[key].value = value;
};
api('assistant/model').then(showModel).catch(err => message(err.message));
