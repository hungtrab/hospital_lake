import {$, el, get, num, page, percent, poll} from './common.js';
import {ring} from './charts.js';
import {L} from './lang.js';
import {DISEASES, PROCEDURE, SPECIALTY} from './words.js';

page('model.html');
const whole = value => percent(value, 1, 0);

async function answer() {
  const box = $('note');
  try {
    const result = await get(`/api/predict?${new URLSearchParams(new FormData($('form')))}`);
    ring($('ring'), result.probability, whole(result.probability));
    box.replaceChildren();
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
  // How often the model is right on patients it did not learn from; no comparison charts for the user.
  const row = (name, value) => el('tr', {}, el('td', {}, name), el('td', {class: 'n'}, el('b', {}, value)));
  $('metrics').replaceChildren(el('tbody', {}, row(L('Correct answers on test patients', 'Đoán đúng trên ca kiểm tra'), percent(m.accuracy)),
    row(L('Test patients', 'Số ca kiểm tra'), num(m.test_rows))));
}, 0);
