// The Vietnamese pages: the language is read once, when the modules load, so this needs a process (a test file) of its own.
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync, readdirSync} from 'node:fs';

Object.defineProperty(globalThis, 'localStorage', {value: {getItem: () => 'vi'}, configurable: true});
const {SCRIPT, origins, texts} = await import('./static/flow-steps.js');
const words = await import('./static/words.js');

test('every text of the data flow exists in Vietnamese', () => {
  for (const mode of Object.keys(SCRIPT)) texts(mode, null).forEach((step, i) => {
    assert.doesNotMatch(JSON.stringify(step), /undefined|null/, `${mode} ${i}`);
    assert.match(step.t, /[àáãạảăâầấẩậắằặđèéẹẻêềếểệìíịỉòóọỏôồốổộơờớợùúụủưừứửựýỳ]/i, `${mode} ${i}`);
  });
  assert.match(origins('speed', null)[2].from, /không phải stream/);
  assert.equal(words.SPECIALTY.CLINICAL, 'Nội khoa');
});

test('every fixed text of the pages has a Vietnamese version', () => {
  const folder = new URL('./static/', import.meta.url);
  let found = 0;
  for (const file of readdirSync(folder).filter(name => name.endsWith('.html'))) {
    const html = readFileSync(new URL(file, folder), 'utf8');
    for (const [, tag, attributes, text] of html.matchAll(/<(title|h1|h2|span|p|button|option|small|th)\b([^>]*)>([^<]+)</g)) {
      found++;
      assert.match(attributes, /data-vi="[^"]+"/, `${file}: <${tag}> ${text}`);
    }
  }
  assert.ok(found > 30);
});
