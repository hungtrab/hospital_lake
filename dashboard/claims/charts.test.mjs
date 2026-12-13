import test from 'node:test';
import assert from 'node:assert/strict';
import {ticks} from './static/charts.js';

test('axis steps are round and cover the values', () => {
  assert.deepEqual(ticks(0, 8), [0, 2, 4, 6, 8]);
  for (const [low, high] of [[0, 9137], [41234, 43871], [0, 0.07], [0, 1]]) {
    const marks = ticks(low, high);
    assert.ok(marks[0] <= low && marks.at(-1) >= high && marks.length <= 7, `${low}..${high}: ${marks}`);
  }
});

test('an axis of counts has whole steps', () => {
  assert.deepEqual(ticks(0, 9, 4, true), [0, 5, 10]);
  assert.deepEqual(ticks(0, 1, 4, true), [0, 1]);
});
