// Data flow page: plays the pipeline step by step from flow-steps.js (geometry, scripts, texts).
// Blocks keep the colour of their kind; only the intensity shows the state: dim (not reached), done, on (now).
// Arrows exist only for steps up to the current one; there is no preview of the next step.
(() => {
  const NS = 'http://www.w3.org/2000/svg', STAY = 7000, LETTERS = ['A', 'B', 'C'];
  const TEXT = FLOW_TEXT[LANG] || FLOW_TEXT.en;
  // Lanes behind the blocks: [x, y, width, height, label x, label anchor].
  const LANES = {speed: [190, 26, 930, 154, 204], quar: [15, 205, 375, 360, 28], store: [410, 205, 710, 150, 424],
                 batch: [410, 445, 710, 135, 1108, 'end'], serve: [1135, 20, 160, 360, 1147]};
  const page = document.querySelector('.flow-page'), svg = $('flow-svg');
  const calm = matchMedia('(prefers-reduced-motion: reduce)');
  const color = id => FLOW_COLORS[FLOW_NODES[id].kind];
  const target = edge => edge.split('_')[1];
  const draw = (tag, attrs, parent) => {
    const node = document.createElementNS(NS, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    parent.append(node);
    return node;
  };
  const write = (parent, attrs, text) => { draw('text', attrs, parent).textContent = text; };

  // --- the drawing, built once -------------------------------------------------------------
  const defs = draw('defs', {}, svg);
  for (const c of new Set(Object.values(FLOW_COLORS))) {
    const m = draw('marker', {id: 'flow-m' + c.slice(1), viewBox: '0 0 10 10', refX: 9, refY: 5, markerUnits: 'userSpaceOnUse',
                              markerWidth: 13, markerHeight: 13, orient: 'auto'}, defs);
    draw('path', {d: 'M0,0L10,5L0,10z', fill: c}, m);
  }
  const lanes = draw('g', {}, svg), edges = draw('g', {}, svg), nodes = draw('g', {}, svg);
  const dots = draw('g', {}, svg), badges = draw('g', {}, svg), labels = draw('g', {}, svg);
  for (const [key, [x, y, w, h, lx, anchor]] of Object.entries(LANES)) {
    draw('rect', {x, y, width: w, height: h, rx: 12, class: 'flow-lane flow-lane-' + key}, lanes);
    write(labels, {x: lx, y: y + 18, class: 'flow-lane-label' + (key === 'quar' ? ' bad' : ''), 'text-anchor': anchor || 'start'}, TEXT.lanes[key]);
  }
  const halo = {}, line = {}, block = {};
  for (const [id, d] of Object.entries(FLOW_EDGES)) {
    halo[id] = draw('path', {d, class: 'flow-halo'}, edges);
    line[id] = draw('path', {d, class: 'flow-edge dim', 'data-id': id}, edges);
  }
  for (const [id, {x, y, w, h}] of Object.entries(FLOW_NODES)) {
    const g = draw('g', {class: 'flow-node dim', 'data-id': id, style: '--c:' + color(id)}, nodes);
    const [title, tech, note] = TEXT.nodes[id];
    draw('rect', {x, y, width: w, height: h, rx: 9}, g);
    write(g, {x: x + 10, y: y + h / 2 - 12, class: 't'}, title);
    write(g, {x: x + 10, y: y + h / 2 + 6, class: 'k'}, tech);
    write(g, {x: x + 10, y: y + h / 2 + 22, class: 's'}, note);
    block[id] = g;
  }

  const legend = $('flow-legend');
  for (const kind of Object.keys(FLOW_COLORS)) {
    const item = el('span'); const swatch = el('i'); swatch.style.background = FLOW_COLORS[kind];
    item.append(swatch, t('flow.legend.' + kind)); legend.append(item);
  }
  legend.append(el('span', t('flow.legend.states'), 'muted'));

  // --- state -------------------------------------------------------------------------------
  let mode = 'speed', step = 0, playing = true, elapsed = 0, last = null;
  const parts = s => s.A ? [...LETTERS.filter(k => s[k]).map(k => s[k]), ...(s.pre ? [s.pre] : [])] : [s];
  function setEdge(id, state) {
    const path = line[id], c = color(target(id));
    path.setAttribute('class', 'flow-edge ' + state);
    halo[id].style.display = state === 'dim' ? 'none' : '';
    if (state === 'dim') { path.removeAttribute('marker-end'); path.style.stroke = ''; }
    else { path.setAttribute('marker-end', `url(#flow-m${c.slice(1)})`); path.style.stroke = c; }
  }

  function box(title, body, writes, tint) {
    const node = el('div', undefined, 'box' + (tint ? ' o' : ''));
    if (tint) node.style.setProperty('--c', tint);
    node.append(el('h4', title), el('pre', body));
    if (writes) { const w = el('div', t('flow.table') + ': ', 'writes'); w.append(el('code', writes)); node.append(w); }
    return node;
  }

  function panel(s, text, total) {
    const root = $('flow-panel'), head = el('div', undefined, 'step-head');
    head.append(el('span', t('flow.step', {n: step + 1, total, title: text.t})), el('span', t('flow.wait', {text: text.wait}), 'wait'));
    if (text.clock) head.append(el('span', text.clock, 'clock'));
    const io = el('div', undefined, 'io'), what = el('p', undefined, 'what');
    io.append(box(t('flow.in'), text.inp), el('div', '→', 'arrow'));
    if (s.A) {
      const outs = el('div', undefined, 'outs');
      LETTERS.filter(k => s[k]).forEach((k, n) => {
        const b = text[k], name = b.t.split('→').pop().trim();
        if (n) what.append(el('br'));
        what.append(b.t + ': ' + b.what);
        outs.append(box(t('flow.outBranch', {k, name}), b.out, b.writes, color(s[k].on[0])));
      });
      io.append(outs);
    } else {
      what.textContent = text.what;
      io.append(box(t('flow.out'), text.out, text.writes, color(s.on[s.on.length - 1])));
    }
    root.replaceChildren(head, what, io, el('div', t('flow.next', {text: text.next}), 'next'));
  }

  function render() {
    const steps = FLOW_SCRIPT[mode], s = steps[step], texts = TEXT[mode];
    for (const g of Object.values(block)) g.setAttribute('class', 'flow-node dim');
    for (const id of Object.keys(FLOW_EDGES)) setEdge(id, 'dim');
    const seen = {};
    steps.slice(0, step + 1).forEach((p, k) => parts(p).forEach(q => {
      for (const id of q.on) seen[id] = k;
      if (k < step) for (const id of q.e || []) setEdge(id, 'done');
    }));
    for (const [id, k] of Object.entries(seen)) block[id].setAttribute('class', 'flow-node ' + (k === step ? 'on' : 'done'));
    dots.replaceChildren();
    for (const q of parts(s)) for (const id of q.e || []) {
      setEdge(id, 'on');
      if (!calm.matches) {
        const dot = draw('circle', {r: 6, fill: color(target(id)), class: 'flow-dot'}, dots);
        draw('animateMotion', {dur: '1.6s', repeatCount: 'indefinite', path: FLOW_EDGES[id]}, dot);
      }
    }
    badges.replaceChildren();
    for (const [id, k] of Object.entries(seen)) {
      const {x, y, w} = FLOW_NODES[id];
      const g = draw('g', {class: 'flow-badge', 'data-id': id}, badges);
      draw('circle', {cx: x + w - 2, cy: y + 2, r: 11, fill: k === step ? '#183343' : color(id)}, g);
      write(g, {x: x + w - 2, y: y + 6.5, 'text-anchor': 'middle'}, String(k + 1));
    }
    panel(s, texts[step], steps.length);
    $('flow-dots').replaceChildren(...steps.map((_, k) => {
      const b = el('button', String(k + 1));
      b.type = 'button'; b.className = k < step ? 'done' : '';
      b.setAttribute('aria-label', t('flow.stepN', {n: k + 1}));
      if (k === step) b.setAttribute('aria-current', 'step');
      b.addEventListener('click', () => go(k));
      return b;
    }));
    if (!playing) svg.pauseAnimations();
    elapsed = 0;
  }

  function go(k) { const n = FLOW_SCRIPT[mode].length; step = (k + n) % n; render(); }
  function setPlaying(on) {
    playing = on;
    const button = $('flow-play');
    // The label says what a click does; no aria-pressed, or "Pause, pressed" would read as paused.
    button.setAttribute('aria-label', t(on ? 'flow.pause' : 'flow.play'));
    // Announce steps chosen by hand, not every automatic step.
    $('flow-panel').setAttribute('aria-live', on ? 'off' : 'polite');
    button.replaceChildren(icon(on ? 'pause' : 'play'));
    page.classList.toggle('paused', !on);
    if (on) svg.unpauseAnimations(); else svg.pauseAnimations();
  }
  function setMode(next) {
    mode = next;
    for (const b of document.querySelectorAll('#flow-mode button')) b.setAttribute('aria-pressed', String(b.dataset.mode === mode));
    go(0);
  }

  $('flow-next').addEventListener('click', () => go(step + 1));
  $('flow-prev').addEventListener('click', () => go(step - 1));
  $('flow-play').addEventListener('click', () => setPlaying(!playing));
  for (const b of document.querySelectorAll('#flow-mode button')) b.addEventListener('click', () => setMode(b.dataset.mode));

  // One frame loop. A hidden tab gets no frames; the first frame back counts as at most one second.
  const bar = document.querySelector('#flow-progress i');
  (function tick(now) {
    if (playing && last !== null) { elapsed += Math.min(now - last, 1000); if (elapsed >= STAY) go(step + 1); }
    last = now;
    bar.style.width = Math.min(100, 100 * elapsed / STAY) + '%';
    requestAnimationFrame(tick);
  })(performance.now());
  setMode('speed');
  setPlaying(true);
})();
