import test from 'node:test';
import assert from 'node:assert/strict';
import {RANGES, change, lastWeek, shown, smooth, yearBefore} from './static/overview-data.js';

const days = (n, from = '2025-01-01') => Array.from({length: n}, (_, i) => {
  const d = new Date(Date.parse(from) + i * 864e5).toISOString().slice(0, 10);
  return {day: d, admissions: 10 + i, discharges: 5, deaths: 1, in_hospital: 100 + i};
});

test('a range keeps the newest days, and the whole history when asked', () => {
  const rows = days(500);
  assert.equal(shown(rows, 'weeks').length, RANGES.weeks);
  assert.equal(shown(rows, 'weeks').at(-1), rows.at(-1));
  assert.equal(shown(rows, 'months').length, RANGES.months);
  assert.equal(shown(rows, 'all').length, 500);
});

test('a 7-day average starts once seven days are known', () => {
  assert.deepEqual(smooth([7, 7, 7, 7, 7, 7, 14, 21]), [null, null, null, null, null, null, 8, 10]);
  assert.deepEqual(smooth([1, null, 3], 2), [null, null, null]);
});

test('a year earlier is the same weekday 52 weeks before', () => {
  const rows = days(400), before = yearBefore(rows);
  assert.equal(before[364].day, '2025-01-01');
  assert.equal(before[363], null);
  assert.equal(new Date(before[399].day).getUTCDay(), new Date(rows[399].day).getUTCDay());
});

test('the change against the past is signed, and missing when the past is', () => {
  assert.equal(change(110, 100), '+10.0%');
  assert.equal(change(95, 100), '−5.0%');
  assert.equal(change(5, 0), null);
  assert.equal(change(5, undefined), null);
});

test('the last seven whole days are compared with the same seven days a year before', () => {
  const rows = days(400);
  const week = lastWeek(rows, 'admissions');
  assert.equal(week.now, [393, 394, 395, 396, 397, 398, 399].reduce((s, i) => s + 10 + i, 0));
  assert.equal(week.before, [29, 30, 31, 32, 33, 34, 35].reduce((s, i) => s + 10 + i, 0));
  assert.equal(lastWeek(days(100), 'admissions').before, null);
});
