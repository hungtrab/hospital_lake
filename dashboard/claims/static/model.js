import {$, el, get, num, page, percent, poll} from './common.js';
import {bars, lines} from './charts.js';
import {SPECIALTY} from './words.js';

page('model.html');
const three = value => value.toLocaleString('vi-VN', {minimumFractionDigits: 3, maximumFractionDigits: 3});

async function answer() {
  const box = $('answer');
  try {
    const result = await get(`/api/predict?${new URLSearchParams(new FormData($('form')))}`);
    box.replaceChildren(el('dl', {class: 'figures', style: 'margin-top:20px'}, el('div', {}, el('dt', {}, 'Xác suất nằm quá 3 ngày'), el('dd', {}, percent(result.probability, 1, 0)))), el('div', {id: 'compare'}),
      el('p', {class: 'note', style: 'margin-top:12px'}, 'Hai dòng dưới là tỷ lệ thật trong 6 tháng đầu năm 2025, để so sánh.'));
    bars($('compare'), [{name: 'Mô hình', value: result.probability}, {name: 'Cả chuyên khoa', value: result.baseline}, result.diagnosis_rate != null && {name: `Mã bệnh ${result.diagnosis}`, value: result.diagnosis_rate}].filter(Boolean), {format: v => percent(v, 1, 0)});
  } catch (error) { box.replaceChildren(el('p', {class: 'alert'}, error.message)); }
}

$('form').addEventListener('submit', event => { event.preventDefault(); answer(); });

poll(async () => {
  const {metrics: m, options} = await get('/api/model');
  if (!$('specialty').children.length) {
    $('specialty').replaceChildren(...options.specialties.map(code => el('option', {value: code, selected: code === 'CLINICAL'}, SPECIALTY[code] || code)));
    answer();
  }
  const row = (name, ours, simple) => el('tr', {}, el('td', {}, name), el('td', {class: 'n'}, ours), el('td', {class: 'n'}, simple));
  $('metrics').replaceChildren(el('p', {class: 'note'}, `Kiểm tra trên ${num(m.test_rows)} ca nhập viện từ 01/2026 đến 03/2026, mô hình chưa từng thấy. Học từ ${num(m.training_rows)} ca nửa cuối 2025.`),
    el('table', {}, el('thead', {}, el('tr', {}, el('th', {}, ''), el('th', {class: 'n'}, 'Mô hình'), el('th', {class: 'n'}, 'Đoán theo chuyên khoa'))),
      el('tbody', {}, row('Xếp đúng ca dài trước ca ngắn (AUC)', three(m.auc), three(m.baseline.auc)), row('Đoán đúng', percent(m.accuracy), percent(m.baseline.accuracy)), row('Sai số xác suất (Brier, càng thấp càng tốt)', three(m.brier), three(m.baseline.brier)))),
    el('p', {class: 'note', style: 'margin-top:14px'}, 'Bệnh chính trong nguồn được ghi trên hồ sơ thanh toán, nên có thể chính xác hơn chẩn đoán lúc mới vào. Kết quả ngoài thực tế có thể thấp hơn.'));
  const bands = m.calibration;
  lines($('calibration'), {labels: bands.map(b => percent(b.predicted, 1, 0)), full: bands.map(b => `Dự đoán ${percent(b.predicted, 1, 0)} (${num(b.stays)} ca)`), format: v => percent(v, 1, 0), title: 'Dự đoán so với thực tế',
    series: [{name: 'dự đoán', color: '#257de0', values: bands.map(b => b.predicted)}, {name: 'thực tế', color: '#f47230', values: bands.map(b => b.actual)}]});
}, 0);
