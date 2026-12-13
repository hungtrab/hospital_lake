import {$, el, get, num, page, percent, poll} from './common.js';
import {AMBER, TEAL, bars, lines, ring} from './charts.js';
import {L, LOCALE} from './lang.js';
import {DISEASES, PROCEDURE, SPECIALTY} from './words.js';

page('model.html');
const three = value => value.toLocaleString(LOCALE, {minimumFractionDigits: 3, maximumFractionDigits: 3}), whole = value => percent(value, 1, 0);

async function answer() {
  const box = $('compare');
  try {
    const result = await get(`/api/predict?${new URLSearchParams(new FormData($('form')))}`), mean = name => L(`All ${name.toLowerCase()}`, `Mọi ca ${name.toLowerCase()}`);
    ring($('ring'), result.probability, whole(result.probability));
    bars(box, [{name: mean(SPECIALTY[$('specialty').value]), value: result.baseline}, result.diagnosis_rate != null && {name: mean(DISEASES[result.diagnosis] || result.diagnosis), value: result.diagnosis_rate}].filter(Boolean), {format: whole, most: 1});
  } catch (error) {
    $('ring').replaceChildren();
    box.replaceChildren(error.status === 400 ? L('Check the age and the disease code, for example J18.9', 'Kiểm tra lại tuổi và mã bệnh, ví dụ J18.9') : error.message);
  }
}

$('form').addEventListener('submit', event => event.preventDefault());
$('form').addEventListener('change', () => { if ($('form').reportValidity()) answer(); });
$('diseases').append(...Object.entries(DISEASES).map(([code, name]) => el('option', {value: code}, name)));
$('procedure').append(...Object.entries(PROCEDURE).map(([code, name]) => el('option', {value: code}, name)));

poll(async () => {
  const {metrics: m, options} = await get('/api/model');
  if (!$('specialty').children.length) {
    $('specialty').replaceChildren(...options.specialties.map(code => el('option', {value: code, selected: code === 'CLINICAL'}, SPECIALTY[code] || code)));
    answer();
  }
  const row = (name, ours, simple) => el('tr', {}, el('td', {}, name), el('td', {class: 'n'}, el('b', {}, ours)), el('td', {class: 'n'}, simple));
  $('metrics').replaceChildren(el('thead', {}, el('tr', {}, el('th'), el('th', {class: 'n'}, L('Model', 'Mô hình')), el('th', {class: 'n'}, L('Guess', 'Đoán')))),
    el('tbody', {}, row(L('Correct answers', 'Đoán đúng'), percent(m.accuracy), percent(m.baseline.accuracy)), row('AUC', three(m.auc), three(m.baseline.auc)), row(L('Brier score (lower is better)', 'Brier (thấp hơn là tốt)'), three(m.brier), three(m.baseline.brier)),
      row(L('Test patients', 'Số ca kiểm tra'), num(m.test_rows), num(m.test_rows))));
  const bands = m.calibration;
  lines($('calibration'), {labels: bands.map(b => whole(b.predicted)), full: bands.map(b => L(`${num(b.stays)} stays`, `${num(b.stays)} ca`)), format: whole, height: 210, title: L('Predicted and actual', 'Dự đoán và thực tế'),
    series: [{name: L('Predicted', 'Dự đoán'), color: TEAL, values: bands.map(b => b.predicted)}, {name: L('Actual', 'Thực tế'), color: AMBER, values: bands.map(b => b.actual)}]});
}, 0);
