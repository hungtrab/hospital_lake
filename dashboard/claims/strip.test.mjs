import test from 'node:test';
import assert from 'node:assert/strict';
import {arrived, numbered, nowSays, spread, step} from './static/common.js';

test('the newest event carries the total as its number', () => {
  const rows = numbered({totals: {ACCEPTED: 100, REJECTED: 3}}, [{id: 'c'}, {id: 'b'}, {id: 'a'}]);
  assert.deepEqual(rows.map(r => [r.id, r.number]), [['c', 103], ['b', 102], ['a', 101]]);
});

test('numbers stand at every tenth event, further apart when the strip is narrow', () => {
  assert.equal(step(1000, 80), 10);
  assert.equal(step(330, 80), 20);
  assert.equal(step(150, 80), 50);
  assert.equal(step(1000, 0), 10);
});

test('the last group stays marked until the next one comes', () => {
  let state = arrived(null, 100);
  assert.deepEqual(state, {total: 100, after: 100});          // the first answer is not "new"
  state = arrived(state, 109);
  assert.deepEqual(state, {total: 109, after: 100});
  assert.equal(arrived(state, 109), state);
  assert.deepEqual(arrived(state, 112), {total: 112, after: 109});
});

test('"now" names the day of the data the stream is sending', () => {
  assert.equal(nowSays({day: '2026-04-15'}), 'now (15 April)');
  assert.equal(nowSays({day: '2026-05-01'}), 'now (1 May)');
  assert.equal(nowSays(undefined), 'now');
});

test('caught events sit on their own row, side by side when they came together', () => {
  assert.deepEqual(spread([500, 300]), [500, 300]);                  // far apart: where they came
  assert.deepEqual(spread([500, 498, 497]), [500, 491, 482]);        // sent together: one dot beside the other
  assert.deepEqual(spread([]), []);
});
