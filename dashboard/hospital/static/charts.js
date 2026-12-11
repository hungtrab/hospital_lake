// Small SVG charts drawn from API data: columns, lines, a donut, horizontal bars and a sparkline.
// Every mark carries a <title> so hovering shows the exact value.
const SVG_NS = 'http://www.w3.org/2000/svg';
const COLORS = {teal: '#087f82', amber: '#e7a641', red: '#c0533b', blue: '#2f6db5', grey: '#cfdae0'};
const chartNumber = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});

function svgNode(tag, attrs = {}, title) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (title) { const tip = document.createElementNS(SVG_NS, 'title'); tip.textContent = title; node.append(tip); }
  return node;
}
function svgText(svg, attrs, text) {
  const node = svgNode('text', attrs); node.textContent = text; svg.append(node);
}
function niceMax(value) {
  if (value <= 0) return 1;
  const step = 10 ** Math.floor(Math.log10(value)), unit = [1, 2, 2.5, 5, 10].find(u => u * step >= value);
  return unit * step;
}
function chartLegend(series) {
  const box = el('div', undefined, 'legend');
  for (const s of series) {
    const item = el('span'), dot = el('i', undefined, 'dot'); dot.style.background = s.color;
    item.append(dot, s.name); box.append(item);
  }
  return box;
}
function axes(svg, width, height, pad, max) {
  for (const f of [0, 0.5, 1]) {
    const y = pad.top + (height - pad.top - pad.bottom) * (1 - f);
    svg.append(svgNode('line', {x1: pad.left, x2: width - pad.right, y1: y, y2: y, class: 'grid'}));
    svgText(svg, {x: pad.left - 6, y: y + 4, 'text-anchor': 'end', class: 'tick'}, chartNumber.format(max * f));
  }
}
function xLabels(svg, labels, xOf, y, every) {
  labels.forEach((label, i) => {
    if (i % every && i !== labels.length - 1) return;
    svgText(svg, {x: xOf(i), y, 'text-anchor': 'middle', class: 'tick'}, label);
  });
}

// Grouped columns: labels on x, one column per series.
function chartColumns(node, labels, series, height = 180) {
  const width = 600, pad = {top: 10, right: 6, bottom: 22, left: 34};
  const max = niceMax(Math.max(0, ...series.flatMap(s => s.values)));
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'chart', role: 'img'});
  axes(svg, width, height, pad, max);
  const band = (width - pad.left - pad.right) / Math.max(1, labels.length), inner = band * 0.72, bar = inner / series.length;
  const plot = height - pad.top - pad.bottom;
  labels.forEach((label, i) => series.forEach((s, k) => {
    const v = s.values[i] || 0, h = plot * v / max;
    svg.append(svgNode('rect', {x: pad.left + i * band + (band - inner) / 2 + k * bar, y: pad.top + plot - h,
      width: Math.max(1, bar - 1), height: h, rx: 2, fill: s.color}, `${label} · ${s.name}: ${chartNumber.format(v)}`));
  }));
  xLabels(svg, labels, i => pad.left + i * band + band / 2, height - 6, Math.ceil(labels.length / 8));
  node.replaceChildren(svg, chartLegend(series));
}

// Lines over the same labels.
function chartLines(node, labels, series, height = 170) {
  const width = 600, pad = {top: 10, right: 22, bottom: 22, left: 40};
  const max = niceMax(Math.max(0, ...series.flatMap(s => s.values)));
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'chart', role: 'img'});
  axes(svg, width, height, pad, max);
  const plot = height - pad.top - pad.bottom;
  const xOf = i => pad.left + (labels.length > 1 ? i * (width - pad.left - pad.right) / (labels.length - 1) : 0);
  const yOf = v => pad.top + plot * (1 - v / max);
  for (const s of series) {
    svg.append(svgNode('polyline', {points: s.values.map((v, i) => `${xOf(i)},${yOf(v)}`).join(' '), fill: 'none',
      stroke: s.color, 'stroke-width': 2.5, 'stroke-linejoin': 'round', 'stroke-dasharray': s.dashed ? '5 4' : 'none'}));
    s.values.forEach((v, i) => svg.append(svgNode('circle', {cx: xOf(i), cy: yOf(v), r: 3, fill: s.color},
      `${labels[i]} · ${s.name}: ${chartNumber.format(v)}`)));
  }
  xLabels(svg, labels, xOf, height - 6, Math.ceil(labels.length / 7));
  node.replaceChildren(svg, chartLegend(series));
}

// Share of a total as a ring, with the percentage in the middle.
function chartDonut(node, part, total, caption) {
  const r = 58, c = 2 * Math.PI * r, share = total ? part / total : 0;
  const svg = svgNode('svg', {viewBox: '0 0 160 160', class: 'donut', role: 'img'});
  svg.append(svgNode('circle', {cx: 80, cy: 80, r, fill: 'none', stroke: '#e3f2f2', 'stroke-width': 20}));
  svg.append(svgNode('circle', {cx: 80, cy: 80, r, fill: 'none', stroke: COLORS.red, 'stroke-width': 20,
    'stroke-dasharray': `${share * c} ${c}`, transform: 'rotate(-90 80 80)'}, `${chartNumber.format(part)} / ${chartNumber.format(total)}`));
  svgText(svg, {x: 80, y: 80, 'text-anchor': 'middle', class: 'donut-value'}, total ? Math.round(100 * share) + '%' : '—');
  svgText(svg, {x: 80, y: 100, 'text-anchor': 'middle', class: 'tick'}, caption);
  node.replaceChildren(svg);
}

// Horizontal bars: rows of {label, value, text, hot}; width relative to max (default: largest value).
function chartBars(node, rows, max) {
  const top = max || Math.max(1, ...rows.map(r => r.value || 0));
  node.replaceChildren(...rows.map(r => {
    const line = el('div', undefined, 'hbar'), track = el('div', undefined, 'track'), fill = el('i');
    fill.style.width = Math.min(100, 100 * (r.value || 0) / top) + '%';
    if (r.hot) fill.className = 'hot';
    track.append(fill);
    line.title = r.title || '';
    line.append(el('span', r.label), track, el('b', r.text));
    return line;
  }));
}

// A trend line without axes, for a small space.
function chartSpark(node, values, color = COLORS.teal) {
  const width = 300, height = 40, max = Math.max(1, ...values);
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'sparkline', preserveAspectRatio: 'none'});
  if (values.length > 1) svg.append(svgNode('polyline', {fill: 'none', stroke: color, 'stroke-width': 2,
    points: values.map((v, i) => `${(i * width / (values.length - 1)).toFixed(1)},${(height - 3 - (height - 6) * v / max).toFixed(1)}`).join(' ')}));
  node.replaceChildren(svg);
}
