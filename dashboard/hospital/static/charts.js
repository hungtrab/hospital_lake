// Small SVG charts drawn from API data: columns, lines, a donut, horizontal bars, a sparkline and
// pickable columns. A mark with data-tip shows its values at once in a tooltip (pointer or keyboard).
const SVG_NS = 'http://www.w3.org/2000/svg';
const COLORS = {teal: '#087f82', amber: '#e7a641', red: '#c0533b', blue: '#2f6db5', grey: '#cfdae0'};
const chartNumber = new Intl.NumberFormat(NUMBER_LOCALE, {maximumFractionDigits: 1});

function svgNode(tag, attrs = {}, title) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (title) { node.setAttribute('data-tip', title); node.setAttribute('aria-label', title.replaceAll('\n', ', ')); }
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
// One tooltip for every chart: follows the pointer, or sits above a focused mark.
const chartTip = el('div', undefined, 'chart-tip');
chartTip.setAttribute('role', 'tooltip'); chartTip.hidden = true;
function tipTarget(node) { return node && node.closest ? node.closest('[data-tip]') : null; }
function showTip(target, x, y) {
  if (!chartTip.isConnected) document.body.append(chartTip);
  chartTip.textContent = target.getAttribute('data-tip'); chartTip.hidden = false;
  const w = chartTip.offsetWidth, h = chartTip.offsetHeight;
  chartTip.style.left = Math.max(8, Math.min(innerWidth - w - 8, x - w / 2)) + 'px';
  chartTip.style.top = (y - h - 14 < 8 ? y + 18 : y - h - 14) + 'px';
}
document.addEventListener('pointermove', e => { const t = tipTarget(e.target); if (t) showTip(t, e.clientX, e.clientY); else chartTip.hidden = true; });
document.addEventListener('focusin', e => { const t = tipTarget(e.target); if (!t) return; const r = t.getBoundingClientRect(); showTip(t, r.left + r.width / 2, r.top); });
document.addEventListener('focusout', () => { chartTip.hidden = true; });
document.addEventListener('scroll', () => { chartTip.hidden = true; }, true);

// Legend; with redraw, each entry is a button that hides or shows its series (kept on the node across refreshes).
function chartLegend(series, node, redraw) {
  const box = el('div', undefined, 'legend');
  for (const s of series) {
    const dot = el('i', undefined, 'dot'); dot.style.background = s.color;
    const item = el(redraw ? 'button' : 'span'); item.append(dot, s.name);
    if (redraw) {
      item.type = 'button'; item.setAttribute('aria-pressed', String(!node.hiddenSeries?.has(s.name)));
      item.title = t('chart.toggle', {name: s.name});
      item.addEventListener('click', () => {
        const hidden = node.hiddenSeries ||= new Set();
        if (hidden.has(s.name)) hidden.delete(s.name); else hidden.add(s.name);
        redraw();
      });
    }
    box.append(item);
  }
  return box;
}
const shown = (node, series) => series.filter(s => !node.hiddenSeries?.has(s.name));
// A transparent column over one x position: hovering it shows every visible series at that position.
function hoverBand(svg, x, width, pad, height, label, series, i) {
  const lines = [label, ...series.map(s => `${s.name}: ${chartNumber.format(s.values[i] || 0)}`)].join('\n');
  svg.append(svgNode('rect', {x, y: pad.top, width, height: height - pad.top - pad.bottom, class: 'band'}, lines));
}
// Left margin that fits the longest y label (about 7 units per character), at least `least`.
const axisRoom = (max, least) => Math.max(least, 8 + 7 * Math.max(...[0.5, 1].map(f => chartNumber.format(max * f).length)));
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

// Grouped columns: labels on x, one column per series. Hover a position for its values; click the legend to hide a series.
function chartColumns(node, labels, series, height = 180) {
  const width = 600, visible = shown(node, series);
  const max = niceMax(Math.max(0, ...visible.flatMap(s => s.values)));
  const pad = {top: 10, right: 6, bottom: 22, left: axisRoom(max, 34)};
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'chart', role: 'img'});
  axes(svg, width, height, pad, max);
  const band = (width - pad.left - pad.right) / Math.max(1, labels.length), inner = band * 0.72, bar = inner / Math.max(1, visible.length);
  const plot = height - pad.top - pad.bottom;
  labels.forEach((label, i) => {
    visible.forEach((s, k) => {
      const v = s.values[i] || 0, h = plot * v / max;
      svg.append(svgNode('rect', {x: pad.left + i * band + (band - inner) / 2 + k * bar, y: pad.top + plot - h,
        width: Math.max(1, bar - 1), height: h, rx: 2, fill: s.color}));
    });
    hoverBand(svg, pad.left + i * band, band, pad, height, label, visible, i);
  });
  xLabels(svg, labels, i => pad.left + i * band + band / 2, height - 6, Math.ceil(labels.length / 8));
  node.replaceChildren(svg, chartLegend(series, node, () => chartColumns(node, labels, series, height)));
}

// Lines over the same labels. Hover a position for its values; click the legend to hide a series.
function chartLines(node, labels, series, height = 170) {
  const width = 600, all = series;
  series = shown(node, all);
  const max = niceMax(Math.max(0, ...series.flatMap(s => s.values)));
  const pad = {top: 10, right: 22, bottom: 22, left: axisRoom(max, 40)};
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'chart', role: 'img'});
  axes(svg, width, height, pad, max);
  const plot = height - pad.top - pad.bottom;
  const xOf = i => pad.left + (labels.length > 1 ? i * (width - pad.left - pad.right) / (labels.length - 1) : 0);
  const yOf = v => pad.top + plot * (1 - v / max);
  for (const s of series) {
    svg.append(svgNode('polyline', {points: s.values.map((v, i) => `${xOf(i)},${yOf(v)}`).join(' '), fill: 'none',
      stroke: s.color, 'stroke-width': 2.5, 'stroke-linejoin': 'round', 'stroke-dasharray': s.dashed ? '5 4' : 'none'}));
    s.values.forEach((v, i) => svg.append(svgNode('circle', {cx: xOf(i), cy: yOf(v), r: 3, fill: s.color})));
  }
  const step = labels.length > 1 ? (width - pad.left - pad.right) / (labels.length - 1) : width - pad.left - pad.right;
  labels.forEach((label, i) => hoverBand(svg, xOf(i) - step / 2, step, pad, height, label, series, i));
  xLabels(svg, labels, xOf, height - 6, Math.ceil(labels.length / 7));
  node.replaceChildren(svg, chartLegend(all, node, () => chartLines(node, labels, all, height)));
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
    line.setAttribute('data-tip', [r.label, r.text, r.title].filter(Boolean).join('\n'));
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

// Columns that can be picked, e.g. months: items of {label, value, color, tip, empty, key}.
// marks: [{index, text, align}] draw a dashed divider at the left edge of column index.
// The picked column is outlined; Enter or Space picks the focused one.
function chartPick(node, items, {picked, onPick, marks = [], height = 200, every} = {}) {
  // Drawn at the box's own width, so a wide card does not enlarge the text.
  const width = Math.max(320, Math.round(node.clientWidth || 600)), pad = {top: 22, right: 6, bottom: 22, left: 44};
  const max = niceMax(Math.max(0, ...items.map(i => i.value || 0)));
  const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, class: 'chart pick', role: 'group'});
  axes(svg, width, height, pad, max);
  const band = (width - pad.left - pad.right) / Math.max(1, items.length), plot = height - pad.top - pad.bottom;
  items.forEach((item, i) => {
    const x = pad.left + i * band;
    if (item.empty) svg.append(svgNode('rect', {x: x + band * 0.15, y: pad.top + plot - 3, width: band * 0.7, height: 3, class: 'gap'}));
    else {
      const h = plot * (item.value || 0) / max;
      svg.append(svgNode('rect', {x: x + band * 0.12, y: pad.top + plot - h, width: Math.max(1, band * 0.76), height: h, rx: 2,
        fill: item.color, class: item.key === picked ? 'picked' : ''}));
    }
    const hit = svgNode('rect', {x, y: pad.top, width: band, height: plot, class: 'band' + (onPick && !item.empty ? ' can-pick' : '')}, item.tip);
    if (onPick && !item.empty) {
      hit.setAttribute('tabindex', '0'); hit.setAttribute('role', 'button');
      hit.setAttribute('aria-pressed', String(item.key === picked));
      hit.addEventListener('click', () => onPick(item.key));
      hit.addEventListener('keydown', e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onPick(item.key); } });
    }
    svg.append(hit);
  });
  for (const m of marks) {
    const x = pad.left + m.index * band, end = m.align === 'end' || x + 7 * m.text.length > width - pad.right;
    svg.append(svgNode('line', {x1: x, x2: x, y1: pad.top - 14, y2: height - pad.bottom, class: 'divider'}));
    svgText(svg, {x: x + (end ? -5 : 5), y: pad.top - 6, 'text-anchor': end ? 'end' : 'start', class: 'tick mark'}, m.text);
  }
  xLabels(svg, items.map(i => i.label), i => pad.left + i * band + band / 2, height - 6, every || Math.ceil(items.length / 12));
  node.replaceChildren(svg);
}
