// Small SVG charts: lines, columns and horizontal bars, each with a tooltip and a table of its values for screen readers.
import {el, num} from './common.js';

export const TEAL = '#008c99', AMBER = '#c77d12';
const NS = 'http://www.w3.org/2000/svg';
const node = (tag, attributes, text) => {
  const result = document.createElementNS(NS, tag);
  for (const [name, value] of Object.entries(attributes)) result.setAttribute(name, value);
  if (text != null) result.textContent = text;
  return result;
};

/** Round axis steps covering low..high. */
export function ticks(low, high, count = 4, whole = false) {
  const rough = (high - low || Math.abs(high) || 1) / count, power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10].map(m => m * power).find(s => s >= rough * 0.999 && (!whole || Number.isInteger(s)));
  const result = [];
  for (let v = Math.floor(low / step + 1e-9) * step; v < high + step * 0.999; v += step) result.push(+v.toPrecision(12));
  return result;
}

function frame(box, {labels, low, high, every, format, height = 260}) {
  const width = Math.max(320, box.clientWidth || 640), left = 58, right = 12, top = 14, bottom = 28;
  const marks = ticks(low, high, 4, format === num), y0 = marks[0], y1 = marks.at(-1);
  const svg = node('svg', {viewBox: `0 0 ${width} ${height}`, role: 'img'});
  const y = value => top + (height - top - bottom) * (1 - (value - y0) / (y1 - y0 || 1));
  for (const mark of marks) {
    svg.append(node('line', {x1: left, x2: width - right, y1: y(mark), y2: y(mark), class: mark === y0 ? 'base' : 'grid'}),
      node('text', {x: left - 8, y: y(mark) + 4, 'text-anchor': 'end'}, format(mark)));
  }
  const slot = (width - left - right) / labels.length, x = i => left + slot * (i + 0.5);
  every = Math.max(every, Math.ceil(48 / slot));       // labels need 48 px each, also on a phone
  labels.forEach((label, i) => { if (i % every === 0) svg.append(node('text', {x: x(i), y: height - 8, 'text-anchor': 'middle'}, label)); });
  return {svg, x, y, slot, width, height, top, bottom, left, right};
}

function tooltip(box, svg, plot, count, content) {
  const tip = el('div', {class: 'tip', hidden: true}), guide = node('line', {y1: plot.top, y2: plot.height - plot.bottom, class: 'base', visibility: 'hidden'});
  svg.append(guide);
  svg.addEventListener('pointermove', event => {
    const bounds = svg.getBoundingClientRect(), scale = plot.width / bounds.width;
    const i = Math.min(count - 1, Math.max(0, Math.floor(((event.clientX - bounds.left) * scale - plot.left) / plot.slot)));
    tip.replaceChildren(...content(i));
    tip.hidden = false;
    guide.setAttribute('x1', plot.x(i)); guide.setAttribute('x2', plot.x(i)); guide.setAttribute('visibility', 'visible');
    const at = plot.x(i) / scale;
    tip.style.left = `${Math.min(Math.max(0, at + 14 + tip.offsetWidth > bounds.width ? at - tip.offsetWidth - 14 : at + 14), bounds.width)}px`;
    tip.style.top = '10px';
  });
  svg.addEventListener('pointerleave', () => { tip.hidden = true; guide.setAttribute('visibility', 'hidden'); });
  box.append(tip);
}

function table(head, rows) {
  return el('div', {class: 'sr'}, el('table', {}, el('thead', {}, el('tr', {}, head.map(h => el('th', {}, h)))),
    el('tbody', {}, rows.map(row => el('tr', {}, row.map(cell => el('td', {}, cell)))))));
}

/** series: [{name, color, values}]; split: index where the stream takes over from history. */
export function lines(box, {labels, full = labels, series, zero = true, split, format = num, height, title}) {
  box.classList.add('chart');
  const values = series.flatMap(s => s.values).filter(v => v != null);
  const plot = frame(box, {labels, low: zero ? 0 : Math.min(...values), high: Math.max(...values), every: Math.ceil(labels.length / 9), format, height});
  const {svg, x, y} = plot;
  svg.setAttribute('aria-label', title);
  if (split > 0) {
    const at = x(split) - plot.slot / 2;
    svg.append(node('line', {x1: at, x2: at, y1: plot.top, y2: plot.height - plot.bottom, class: 'split'}),
      node('text', {x: at - 7, y: plot.top + 4, 'text-anchor': 'end'}, 'batch'), node('text', {x: at + 7, y: plot.top + 4}, 'stream'));
  }
  for (const s of series) {
    const points = s.values.map((v, i) => v == null ? null : `${x(i)},${y(v)}`).filter(Boolean);
    svg.append(node('polyline', {points: points.join(' '), fill: 'none', stroke: s.color, 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round'}));
    const [cx, cy] = points.at(-1).split(',');
    svg.append(node('circle', {cx, cy, r: 5, fill: s.color, stroke: '#fff', 'stroke-width': 2}));
  }
  box.replaceChildren(svg);
  tooltip(box, svg, plot, labels.length, i => [full[i], ...series.flatMap(s => [el('br'), el('b', {}, s.values[i] == null ? '–' : format(s.values[i])), ` ${s.name}`])]);
  if (series.length > 1) box.append(el('div', {class: 'legend'}, series.map(s => el('span', {}, el('i', {style: `background:${s.color}`}), s.name))));
  box.append(table(['', ...series.map(s => s.name)], full.map((label, i) => [label, ...series.map(s => s.values[i] == null ? '–' : format(s.values[i]))])));
}

export function columns(box, {labels, full = labels, values, color = TEAL, name, format = num, height = 200, wide = 24, title}) {
  box.classList.add('chart');
  const plot = frame(box, {labels, low: 0, high: Math.max(...values, 1), every: Math.ceil(labels.length / 10), format, height});
  const {svg, x, y, slot} = plot, width = Math.min(wide, slot * 0.8);
  svg.setAttribute('aria-label', title);
  values.forEach((value, i) => {
    if (!value) return;
    const top = y(value), base = y(0), left = x(i) - width / 2, r = Math.min(4, base - top);
    svg.append(node('path', {d: `M${left},${base}V${top + r}Q${left},${top} ${left + r},${top}H${left + width - r}Q${left + width},${top} ${left + width},${top + r}V${base}Z`, fill: color}));
  });
  box.replaceChildren(svg);
  tooltip(box, svg, plot, labels.length, i => [full[i], el('br'), el('b', {}, format(values[i])), ` ${name}`]);
  box.append(table(['', name], full.map((label, i) => [label, format(values[i])])));
}

/** rows: [{name, value, note}]: a labelled bar with one number; the note is the hover text. `most` is the value of a full bar. */
export function bars(box, rows, {format = num, most = Math.max(...rows.map(r => r.value), 1e-9)} = {}) {
  box.classList.add('bars');
  box.replaceChildren(...rows.flatMap(r => [el('span', {class: 'name'}, r.name), el('span', {class: 'track', title: r.note}, el('i', {style: `width:${(100 * r.value / most).toFixed(2)}%`})), el('b', {}, format(r.value))]));
}

/** One share as a ring with the number inside. */
export function ring(box, share, text) {
  const svg = node('svg', {viewBox: '0 0 160 160', class: 'ring', role: 'img', 'aria-label': text}), circle = {cx: 80, cy: 80, r: 66, fill: 'none', 'stroke-width': 18};
  svg.append(node('circle', {...circle, stroke: '#e3f2f2'}), node('circle', {...circle, stroke: TEAL, 'stroke-dasharray': `${share * 414.7} 414.7`, transform: 'rotate(-90 80 80)'}),
    node('text', {x: 80, y: 92, 'text-anchor': 'middle'}, text));
  box.replaceChildren(svg);
}
