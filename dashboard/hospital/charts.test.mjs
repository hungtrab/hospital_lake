// Run: node --test dashboard/hospital/charts.test.mjs
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';

const context = {NUMBER_LOCALE: 'en', el: () => ({setAttribute() {}}), document: {addEventListener() {}}};
vm.createContext(context);
vm.runInContext(readFileSync(new URL('./static/charts.js', import.meta.url), 'utf8') + '\n;globalThis.axisRoom = axisRoom;', context);

test('the left margin grows with the longest axis label', () => {
  assert.equal(context.axisRoom(50, 34), 34);
  // "10,000" was drawn in the 34 units of a small chart and lost its first digit.
  assert.ok(context.axisRoom(10000, 34) >= 6 + 6 * 7);
  assert.ok(context.axisRoom(1000000, 34) > context.axisRoom(10000, 34));
});
