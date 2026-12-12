// The Data flow page script as data (static/flow-steps.js): run with `node --test flow.test.mjs`.
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('./static/flow-steps.js', import.meta.url), 'utf8');
const context = {};
vm.createContext(context);
vm.runInContext(source + '\n;globalThis.__ = {FLOW_NODES, FLOW_EDGES, FLOW_COLORS, FLOW_SCRIPT, FLOW_TEXT};', context);
const {FLOW_NODES, FLOW_EDGES, FLOW_COLORS, FLOW_SCRIPT, FLOW_TEXT} = context.__;
const MODES = {speed: 8, batch: 5, quar: 4};
const LETTERS = ['A', 'B', 'C'];
const isBranch = step => 'A' in step;
const branches = step => LETTERS.filter(k => step[k]).map(k => step[k]);
const filled = value => typeof value === 'string' && value.trim().length > 0;

test('script sizes', () => {
  for (const [mode, size] of Object.entries(MODES)) assert.equal(FLOW_SCRIPT[mode].length, size, mode);
});

test('uniform blocks', () => {
  for (const [lang, text] of Object.entries(FLOW_TEXT)) {
    for (const [id, parts] of Object.entries(text.nodes)) {
      assert.equal(parts.length, 3, lang + ' ' + id);
      assert.ok(parts.every(filled), lang + ' ' + id);
    }
    assert.equal(text.nodes.squar[0], text.nodes.quar[0], lang + ': both quarantine blocks share a title');
  }
});

test('every reference exists', () => {
  for (const [id, node] of Object.entries(FLOW_NODES)) {
    for (const key of ['x', 'y', 'w', 'h']) assert.equal(typeof node[key], 'number', id + '.' + key);
    assert.ok(node.kind in FLOW_COLORS, id + ' kind ' + node.kind);
  }
  for (const key of Object.keys(FLOW_EDGES)) {
    const [a, b, extra] = key.split('_');
    assert.equal(extra, undefined, key);
    assert.ok(a in FLOW_NODES && b in FLOW_NODES, key);
    assert.match(FLOW_EDGES[key], /^M[\d.,\sLC]+$/, key);
  }
  for (const [mode, steps] of Object.entries(FLOW_SCRIPT)) {
    for (const step of steps) {
      for (const part of [step, step.pre, ...(isBranch(step) ? branches(step) : [])].filter(Boolean)) {
        for (const id of part.on || []) assert.ok(id in FLOW_NODES, mode + ' node ' + id);
        for (const e of part.e || []) assert.ok(e in FLOW_EDGES, mode + ' edge ' + e);
      }
    }
  }
});

test('each branch ends where its edges point', () => {
  for (const [mode, steps] of Object.entries(FLOW_SCRIPT)) {
    steps.forEach((step, i) => {
      const parts = isBranch(step) ? branches(step) : [step];
      for (const part of parts) {
        const reached = [...part.on, ...(step.pre ? step.pre.on : [])];
        for (const e of part.e || []) assert.ok(reached.includes(e.split('_')[1]), `${mode}[${i}] ${e}`);
      }
      if (step.pre) for (const e of step.pre.e || []) assert.ok(step.pre.on.includes(e.split('_')[1]), `${mode}[${i}] pre ${e}`);
    });
  }
});

test('languages match', () => {
  // clock may be empty: only the speed script follows wall-clock time.
  const plain = ['t', 'wait', 'what', 'inp', 'out', 'writes', 'next'];
  const head = ['t', 'wait', 'inp', 'next'];
  const branch = ['t', 'what', 'out', 'writes'];
  assert.deepEqual(Object.keys(FLOW_TEXT).sort(), ['en', 'vi']);
  for (const text of Object.values(FLOW_TEXT)) {
    assert.deepEqual(Object.keys(text.nodes).sort(), Object.keys(FLOW_NODES).sort());
    assert.deepEqual(Object.keys(text.lanes).sort(), ['batch', 'quar', 'serve', 'speed', 'store']);
    assert.ok(Object.values(text.lanes).every(filled));
    for (const mode of Object.keys(MODES)) {
      assert.equal(text[mode].length, FLOW_SCRIPT[mode].length, mode);
      text[mode].forEach((item, i) => {
        const step = FLOW_SCRIPT[mode][i];
        assert.equal(typeof item.clock, 'string', `${mode}[${i}].clock`);
        if (!isBranch(step)) {
          for (const key of plain) assert.ok(filled(item[key]), `${mode}[${i}].${key}`);
          return;
        }
        for (const key of head) assert.ok(filled(item[key]), `${mode}[${i}].${key}`);
        assert.deepEqual(LETTERS.filter(k => item[k]), LETTERS.filter(k => step[k]), `${mode}[${i}] branches`);
        for (const k of LETTERS.filter(k => step[k])) {
          for (const key of branch) assert.ok(filled(item[k][key]), `${mode}[${i}].${k}.${key}`);
        }
      });
    }
  }
});

test('speed clocks never go backwards', () => {
  for (const [lang, text] of Object.entries(FLOW_TEXT)) {
    const seconds = text.speed.map(s => s.clock.match(/(\d\d):(\d\d)(?::(\d\d))?/)).filter(Boolean)
      .map(([, h, m, s]) => +h * 3600 + +m * 60 + +(s || 0));
    assert.equal(seconds.length, text.speed.length, lang);
    seconds.forEach((value, i) => { if (i) assert.ok(value >= seconds[i - 1], `${lang} speed[${i}] ${text.speed[i].clock}`); });
  }
});

test('texts make no claim the pipeline does not do', () => {
  const all = JSON.stringify(FLOW_TEXT);
  // bronze_to_silver keeps the UTC timestamps it reads; nothing converts time zones.
  assert.doesNotMatch(all, /UTC/);
  // data_issues.py lists catalog and logic codes only; garbage is counted on Stream health, not there.
  assert.doesNotMatch(all, /only counted|chỉ đếm/);
  // ⏮ goes back one step; the script loops to step 1 by itself.
  assert.doesNotMatch(all, /⏮/);
  // live_daily_gold recounts every event in silver.realtime_events, not only today's.
  assert.doesNotMatch(all, /of today|hôm nay/);
  // Reloading after a fix runs cleaning and aggregation, not cleaning alone.
  assert.doesNotMatch(all, /only the cleaning step|chỉ cần chạy lại bước làm sạch/);
  for (const text of Object.values(FLOW_TEXT)) {
    // Stream events nest their fields in payload (AGENTS.md §12).
    assert.match(text.speed[0].out, /"payload"/);
    // Bronze quarantine also holds readable events with invalid values (realtime_aggregates.validate_payload).
    assert.match(text.nodes.squar[2], /invalid|sai giá trị/);
    assert.match(text.speed[3].C.what, /INVALID_VITAL|400/);
  }
});

test('both scripts say the batch layer rebuilds the stream part every day', () => {
  // spark/batch/nightly_recompute.py: ScheduledSparkApplication nightly-recompute, 01:17 UTC = 08:17 in Vietnam.
  const daily = {en: /Every day at 08:17/, vi: /Mỗi ngày lúc 08:17/};
  for (const [lang, text] of Object.entries(FLOW_TEXT)) {
    assert.match(text.batch[0].what, daily[lang]);
    assert.match(text.speed[7].what, daily[lang]);
  }
});

test('speed step 4 has three branches, C is bad', () => {
  const step = FLOW_SCRIPT.speed[3];
  assert.ok(step.A && step.B && step.C);
  assert.equal(step.C.bad, true);
  assert.deepEqual([...step.C.on], ['squar', 'quar']);
  assert.ok(FLOW_SCRIPT.quar[3].on.includes('bronze'));
  assert.ok(FLOW_SCRIPT.quar[3].on.includes('silver'));
});
