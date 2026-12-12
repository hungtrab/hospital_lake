import test from 'node:test';
import assert from 'node:assert/strict';
import {COLORS, EDGES, KINDS, NODES, SCRIPT, texts} from './static/flow-steps.js';

const ROW = {partition: 1, offset: 75777, event_type: 'ADMISSION', event_day: '2026-04-15', outcome: 'ACCEPTED', reasons: [], stay_id: 'RDSP2604-1', specialty: 'CLINICAL',
  sex: 'F', age: 68, diagnosis: 'J189', diagnosis_name: 'Pneumonia', hospital_name: 'SANTA CASA', sent_at: '2026-12-13 00:00:01.000', processed_at: '2026-12-13 00:00:09.000'};
const BROKEN = {...ROW, offset: 75778, stay_id: 'RDSP2604-1-fault5', outcome: 'REJECTED', reasons: ['MISSING_DIAGNOSIS'], diagnosis: ''};
const LIVE = {latest: [BROKEN, ROW], totals: {ACCEPTED: 10, REJECTED: 1}, delay_seconds: 9.5};
const parts = s => s.A ? ['A', 'B', 'C'].filter(k => s[k]).map(k => s[k]).concat(s.pre || []) : [s];

test('every step points to blocks and arrows that exist, and its arrows end at its blocks', () => {
  for (const node of Object.values(NODES)) assert.ok(node.kind in COLORS && node.kind in KINDS);
  for (const key of Object.keys(EDGES)) assert.ok(key.split('_').every(id => id in NODES), key);
  for (const [mode, steps] of Object.entries(SCRIPT)) steps.forEach((s, i) => {
    const reached = parts(s).flatMap(p => p.on);
    for (const id of reached) assert.ok(id in NODES, `${mode} ${i} ${id}`);
    for (const e of parts(s).flatMap(p => p.e || [])) assert.ok(e in EDGES && reached.includes(e.split('_')[1]), `${mode} ${i} ${e}`);
  });
});

test('every step has its texts, with and without live data', () => {
  for (const data of [null, LIVE, {...LIVE, latest: []}]) for (const [mode, steps] of Object.entries(SCRIPT)) {
    const script = texts(mode, data);
    assert.equal(script.length, steps.length, mode);
    script.forEach((text, i) => {
      for (const key of ['t', 'wait', 'inp', 'next', ...(steps[i].A ? [] : ['what', 'out', 'writes'])]) assert.ok(text[key], `${mode} ${i} ${key}`);
      for (const k of ['A', 'B', 'C']) {
        assert.equal(k in text, k in steps[i], `${mode} ${i} ${k}`);
        if (text[k]) for (const key of ['t', 'what', 'out', 'writes']) assert.ok(text[k][key], `${mode} ${i} ${k}.${key}`);
      }
      assert.doesNotMatch(JSON.stringify(text), /undefined|NaN|null/, `${mode} ${i}`);
    });
  }
});

test('the example is the newest real event of its kind', () => {
  assert.match(texts('speed', LIVE)[1].out, /75777/);
  assert.match(texts('bad', LIVE)[1].out, /Thiếu mã bệnh/);
});
