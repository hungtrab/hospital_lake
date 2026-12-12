// Overview history chart (static/history.js): periods without records. Run with `node --test history.test.mjs`.
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('./static/history.js', import.meta.url), 'utf8');
const context = {
  COLORS: {}, LOCALE: 'en-GB', NUMBER_LOCALE: 'en-GB', addEventListener() {}, every() {},
  $: () => ({addEventListener() {}}), document: {querySelectorAll: () => []},
  api: () => new Promise(() => {}), t: (key, values) => key + JSON.stringify(values || {}),
};
vm.createContext(context);
vm.runInContext(source + '\n;globalThis.__ = {HIST, setRows, months, monthTip, chartMarks};', context);
const {HIST, setRows, months, monthTip, chartMarks} = context.__;
const plain = value => JSON.parse(JSON.stringify(value));

function days(first, last, value, from) {
  const out = [];
  for (let d = new Date(first + 'T00:00:00Z'); d <= new Date(last + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 1))
    out.push([d.toISOString().slice(0, 10), 'ICU', value, value, from]);
  return out;
}
const DATA = [...days('2026-07-01', '2026-08-31', 100, 'batch'), ['2026-09-01', 'ICU', 30, 30, 'batch'],
  ...days('2026-12-05', '2026-12-11', 10, 'batch'), ...days('2026-12-12', '2026-12-12', 12, 'live')];

test('months without records are gaps, and the day the records stop is not a month of its own', () => {
  setRows(DATA);
  assert.deepEqual(plain(HIST.gaps), [{from: '2026-09-01', to: '2026-12-05'}]);
  const list = months();
  assert.deepEqual(plain(list.map(m => [m.key, !!m.empty])),
    [['2026-07', false], ['2026-08', false], ['2026-09', true], ['2026-10', true], ['2026-11', true], ['2026-12', false]]);
  assert.equal(list[1].value / list[1].days, 100);
  assert.match(monthTip(list[3], list), /ov\.hist\.gapTip.*01\/09\/2026.*05\/12\/2026/);
});

test('the chart marks where the records stop and resume', () => {
  setRows(DATA);
  assert.deepEqual(plain(chartMarks(months())).map(m => [m.index, m.text]),
    [[2, 'ov.hist.dataTo{"date":"01/09"}'], [5, 'ov.hist.dataFrom{"date":"05/12"}']]);
});

test('without a gap every day counts and the speed layer is marked', () => {
  setRows([...days('2026-07-01', '2026-08-10', 5, 'batch'), ...days('2026-08-14', '2026-08-20', 5, 'live')]);
  assert.equal(HIST.gaps.length, 0);
  assert.equal(HIST.rows.length, 48);
  assert.deepEqual(plain(chartMarks(months())).map(m => [m.index, m.text]), [[1, 'ov.hist.liveFrom{"date":"14/08"}']]);
});
