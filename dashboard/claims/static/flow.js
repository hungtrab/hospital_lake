// Plays the way of the data step by step (flow-steps.js). Blocks keep the colour of their kind; the intensity shows the
// state: pale = not reached, strong border = done, filled = now. The example is the newest real event of the stream.
import {$, el, get, live, page} from './common.js';
import {COLORS, EDGES, KINDS, LANES, NODES, SCRIPT, origins, texts} from './flow-steps.js';

page('flow.html');
const NS = 'http://www.w3.org/2000/svg', STAY = 7000, LETTERS = ['A', 'B', 'C'];
const svg = $('flow-svg'), calm = matchMedia('(prefers-reduced-motion: reduce)');
const color = id => COLORS[NODES[id].kind], target = edge => edge.split('_')[1];
const draw = (tag, attributes, parent, text) => {
  const node = document.createElementNS(NS, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text != null) node.textContent = text;
  parent.append(node);
  return node;
};

// the drawing, built once
const defs = draw('defs', {}, svg);
for (const c of Object.values(COLORS)) {
  const marker = draw('marker', {id: 'm' + c.slice(1), viewBox: '0 0 10 10', refX: 9, refY: 5, markerUnits: 'userSpaceOnUse', markerWidth: 13, markerHeight: 13, orient: 'auto'}, defs);
  draw('path', {d: 'M0,0L10,5L0,10z', fill: c}, marker);
}
const [lanes, edges, nodes, dots, badges, labels] = Array.from({length: 6}, () => draw('g', {}, svg));
for (const [key, [x, y, width, height, labelX, anchor, label]] of Object.entries(LANES)) {
  draw('rect', {x, y, width, height, rx: 12, class: `lane lane-${key}`}, lanes);
  draw('text', {x: labelX, y: y + 18, class: 'lane-label', 'text-anchor': anchor}, labels, label);
}
const halo = {}, line = {}, block = {};
for (const [id, d] of Object.entries(EDGES)) {
  halo[id] = draw('path', {d, class: 'halo'}, edges);
  line[id] = draw('path', {d, class: 'edge dim'}, edges);
}
for (const [id, {x, y, w, h, text: [title, tech, note]}] of Object.entries(NODES)) {
  const g = block[id] = draw('g', {class: 'node dim', style: `--c:${color(id)}`}, nodes);
  draw('rect', {x, y, width: w, height: h, rx: 9}, g);
  draw('text', {x: x + 10, y: y + h / 2 - 12, class: 't'}, g, title);
  draw('text', {x: x + 10, y: y + h / 2 + 6, class: 'k'}, g, tech);
  draw('text', {x: x + 10, y: y + h / 2 + 23, class: 's'}, g, note);
}
$('flow-legend').append(...Object.entries(KINDS).map(([kind, name]) => el('span', {}, el('i', {style: `background:${COLORS[kind]}`}), name)));

let mode = 'speed', step = 0, playing = true, elapsed = 0, last = null, script = texts(mode, null), waiting = true;
const parts = s => s.A ? [...LETTERS.filter(k => s[k]).map(k => s[k]), ...(s.pre ? [s.pre] : [])] : [s];

function setEdge(id, state) {
  const c = color(target(id));
  line[id].setAttribute('class', `edge ${state}`);
  halo[id].style.display = state === 'dim' ? 'none' : '';
  if (state === 'dim') { line[id].removeAttribute('marker-end'); line[id].style.stroke = ''; }
  else { line[id].setAttribute('marker-end', `url(#m${c.slice(1)})`); line[id].style.stroke = c; }
}

const box = (title, body, writes, tint) => el('div', {class: 'box', style: tint && `--c:${tint}`}, el('h3', {}, title), el('pre', {}, body),
  writes && el('small', {}, 'Ghi vào: ', el('b', {}, writes)));

function panel() {
  const s = SCRIPT[mode][step], text = script[step];
  const outs = s.A ? LETTERS.filter(k => s[k]).map(k => box(text[k].t, text[k].out, text[k].writes, color(s[k].on[0])))
    : [box('Ra', text.out, text.writes, color(s.on.at(-1)))];
  $('flow-now').replaceChildren(el('h2', {}, `Bước ${step + 1}/${script.length}: ${text.t}`),
    el('p', {class: 'note'}, `Thời gian: ${text.wait}`, text.clock && ` (lúc ${text.clock})`));
  $('flow-panel').replaceChildren(
    ...(s.A ? LETTERS.filter(k => s[k]).map(k => el('p', {class: 'what'}, el('b', {}, text[k].t.split('→').pop().trim()), ': ' + text[k].what)) : [el('p', {class: 'what'}, text.what)]),
    el('div', {class: 'io'}, box('Vào', text.inp), el('div', {class: 'outs'}, outs)),
    el('p', {class: 'note'}, `Tiếp theo: ${text.next}`));
}

function render() {
  const steps = SCRIPT[mode], seen = {};
  for (const id of Object.keys(EDGES)) setEdge(id, 'dim');
  steps.slice(0, step + 1).forEach((s, k) => parts(s).forEach(part => {
    for (const id of part.on) seen[id] = k;
    if (k < step) for (const id of part.e || []) setEdge(id, 'done');
  }));
  for (const [id, g] of Object.entries(block)) g.setAttribute('class', 'node ' + (seen[id] === step ? 'on' : id in seen ? 'done' : 'dim'));
  dots.replaceChildren();
  for (const part of parts(steps[step])) for (const id of part.e || []) {
    setEdge(id, 'on');
    if (calm.matches) continue;
    const dot = draw('circle', {r: 7, fill: color(target(id)), class: 'dot'}, dots);
    draw('animateMotion', {dur: '1.6s', repeatCount: 'indefinite', path: EDGES[id]}, dot);
  }
  badges.replaceChildren();
  for (const [id, k] of Object.entries(seen)) {
    const {x, y, w} = NODES[id], g = draw('g', {class: 'badge'}, badges);
    draw('circle', {cx: x + w - 2, cy: y + 2, r: 12, fill: k === step ? '#14252d' : color(id)}, g);
    draw('text', {x: x + w - 2, y: y + 6.5, 'text-anchor': 'middle'}, g, k + 1);
  }
  $('flow-dots').replaceChildren(...steps.map((_, k) => el('button', {type: 'button', class: k < step && 'done', 'aria-label': `Bước ${k + 1}`, 'aria-current': k === step && 'step', onclick: () => go(k)}, k + 1)));
  if (!playing) svg.pauseAnimations();
  elapsed = 0;
  panel();
}

let trace = null;
function showOrigins() {
  $('origin-note').textContent = mode === 'batch' ? 'Cùng một ca thật, đọc từ ba bảng của luồng batch.' : 'Cùng một sự kiện thật vừa tới, đọc từ các bảng của luồng stream.';
  $('origins').replaceChildren(...origins(mode, trace).map(o => el('div', {class: 'box', style: `--c:${COLORS[o.layer]}`}, el('h3', {}, o.t),
    el('p', {}, el('b', {}, 'Lấy từ: '), o.from), el('p', {}, el('b', {}, 'Spark làm: '), o.what), el('pre', {}, o.out), el('small', {}, 'Bảng: ', el('b', {}, o.writes)))));
}
async function loadTrace() {
  if (!document.hidden) try { trace = await get('/api/trace'); showOrigins(); } catch { /* the last example stays; the next request tries again */ }
  setTimeout(loadTrace, trace ? 60000 : 10000);
}

/** One example goes through a whole round; a new round takes the newest event. */
function go(k) {
  step = (k + SCRIPT[mode].length) % SCRIPT[mode].length;
  if (step === 0) script = texts(mode, live.data);
  render();
}

function play(on) {
  playing = on;
  $('flow-play').textContent = on ? 'Tạm dừng' : 'Chạy tiếp';
  $('flow-panel').setAttribute('aria-live', on ? 'off' : 'polite');    // announce only the steps chosen by hand
  document.querySelector('.flow-page').classList.toggle('paused', !on);
  if (on) svg.unpauseAnimations(); else svg.pauseAnimations();
}

const modes = [...document.querySelectorAll('#flow-mode button')];
function choose(next) {
  mode = next;
  for (const button of modes) button.setAttribute('aria-pressed', String(button.dataset.mode === mode));
  showOrigins();
  go(0);
}
for (const button of modes) button.addEventListener('click', () => choose(button.dataset.mode));
$('flow-prev').addEventListener('click', () => go(step - 1));
$('flow-next').addEventListener('click', () => go(step + 1));
$('flow-play').addEventListener('click', () => play(!playing));
live.listeners.push(data => {                          // the first answer fills the example of the running round
  if (waiting) { waiting = false; script = texts(mode, data); panel(); }
});

// A hidden tab gets no frames; the first frame back counts as at most one second.
const bar = document.querySelector('#flow-progress i');
(function tick(now) {
  if (playing && last !== null) { elapsed += Math.min(now - last, 1000); if (elapsed >= STAY) go(step + 1); }
  last = now;
  bar.style.width = `${Math.min(100, 100 * elapsed / STAY)}%`;
  requestAnimationFrame(tick);
})(performance.now());
choose('speed');
loadTrace();
