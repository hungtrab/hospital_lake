import {$, el, get, num, page, percent, poll} from './common.js';
import {bars, lines} from './charts.js';
import {DISEASES, PROCEDURE, SPECIALTY} from './words.js';

page('model.html');
const three = value => value.toLocaleString('vi-VN', {minimumFractionDigits: 3, maximumFractionDigits: 3});

async function answer() {
  const box = $('answer');
  try {
    const result = await get(`/api/predict?${new URLSearchParams(new FormData($('form')))}`);
    const name = SPECIALTY[$('specialty').value];
    box.replaceChildren(el('p', {class: 'big'}, percent(result.probability, 1, 0)), el('p', {}, 'khả năng nằm quá 3 ngày'), el('div', {id: 'compare'}),
      el('p', {class: 'note'}, 'Chỉ để tham khảo, không thay tư vấn y khoa.'));
    bars($('compare'), [{name: 'Ca này', value: result.probability}, {name: `Trung bình ${name.toLowerCase()}`, value: result.baseline}, result.diagnosis_rate != null && {name: `Trung bình ${DISEASES[result.diagnosis]?.toLowerCase() || 'mã ' + result.diagnosis}`, value: result.diagnosis_rate}].filter(Boolean), {format: v => percent(v, 1, 0)});
  } catch (error) { box.replaceChildren(el('p', {class: 'alert'}, error.message)); }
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
  const row = (name, ours, simple) => el('tr', {}, el('td', {}, name), el('td', {class: 'n'}, ours), el('td', {class: 'n'}, simple));
  $('metrics').replaceChildren(el('table', {}, el('thead', {}, el('tr', {}, el('th', {}, ''), el('th', {class: 'n'}, 'Mô hình'), el('th', {class: 'n'}, 'Đoán theo khoa'))),
    el('tbody', {}, row('Đoán đúng', percent(m.accuracy), percent(m.baseline.accuracy)), row('AUC (cao hơn là tốt)', three(m.auc), three(m.baseline.auc)), row('Brier (thấp hơn là tốt)', three(m.brier), three(m.baseline.brier)))),
    el('p', {class: 'note', style: 'margin-top:12px'}, `Kiểm tra trên ${num(m.test_rows)} ca đầu năm 2026`));
  const bands = m.calibration;
  lines($('calibration'), {labels: bands.map(b => percent(b.predicted, 1, 0)), full: bands.map(b => `Dự đoán ${percent(b.predicted, 1, 0)} (${num(b.stays)} ca)`), format: v => percent(v, 1, 0), height: 220, title: 'Dự đoán so với thực tế',
    series: [{name: 'dự đoán', color: '#257de0', values: bands.map(b => b.predicted)}, {name: 'thực tế', color: '#f47230', values: bands.map(b => b.actual)}]});
}, 0);
