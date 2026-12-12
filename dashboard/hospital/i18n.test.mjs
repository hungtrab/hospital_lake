// Translation coverage for static/i18n.js: run with `node --test i18n.test.mjs`.
import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync, readdirSync} from 'node:fs';
import vm from 'node:vm';

const dir = new URL('./static/', import.meta.url);
const read = name => readFileSync(new URL(name, dir), 'utf8');

function load(lang) {
  const storage = {getItem: () => lang};
  const context = {localStorage: storage, document: {documentElement: {}, querySelectorAll: () => [],
                   querySelector: () => null, getElementById: () => null}, location: {}};
  vm.createContext(context);
  vm.runInContext(read('i18n.js') + '\n;globalThis.__ = {STRINGS, t, term, serverText, LANG};', context);
  return context.__;
}

test('both languages define the same keys (English-only singulars aside)', () => {
  const {STRINGS} = load('en');
  const en = Object.keys(STRINGS.en).filter(k => !k.endsWith('.one')).sort();
  const vi = Object.keys(STRINGS.vi).sort();
  assert.deepEqual(vi, en);
});

test('every key used by markup and scripts exists', () => {
  const {STRINGS} = load('en');
  const used = new Set();
  for (const file of readdirSync(dir)) {
    const text = read(file);
    if (file.endsWith('.html')) {
      for (const m of text.matchAll(/data-i18n(?:-placeholder|-aria-label|-title|-content)?="([^"]+)"/g)) used.add(m[1]);
      for (const m of text.matchAll(/name="i18n-title" content="([^"]+)"/g)) used.add(m[1]);
    } else if (file.endsWith('.js') && file !== 'i18n.js') {
      for (const m of text.matchAll(/\bt\('([a-zA-Z0-9_.]+)'/g)) used.add(m[1]);
    }
  }
  const missing = [...used].filter(k => !k.endsWith('.') && !(k in STRINGS.en));
  assert.deepEqual(missing, []);
  assert.ok(used.size > 150, `only ${used.size} keys found`);
});

test('defaults to English, switches to Vietnamese, translates API text', () => {
  const en = load(null), vi = load('vi');
  assert.equal(en.LANG, 'en');
  assert.equal(en.t('index.patientsCount', {n: 1}), '1 patient');
  assert.equal(en.t('index.patientsCount', {n: 3}), '3 patients');
  assert.equal(vi.t('index.patientsCount', {n: 1}), '1 người');
  assert.equal(en.term('Tim mạch'), 'Cardiology');
  assert.equal(en.term('Buồng 012'), 'Room 012');
  assert.equal(vi.term('Tim mạch'), 'Tim mạch');
  assert.equal(en.term('E-BM-1'), 'E-BM-1');
  assert.equal(en.serverText('Khoa không hợp lệ.'), 'Invalid department.');
  assert.equal(en.serverText('unknown message'), 'unknown message');
});

test('static markup carries no hard-coded Vietnamese', () => {
  for (const file of readdirSync(dir).filter(f => f.endsWith('.html'))) {
    const text = read(file).replace(/lang="vi">Tiếng Việt</g, '').replaceAll('São Paulo', '');
    assert.doesNotMatch(text, /[àáạảãâầấậẩẫăằắặẳẵèéẹẻẽêềếệểễìíịỉĩòóọỏõôồốộổỗơờớợởỡùúụủũưừứựửữỳýỵỷỹđ]/i, file);
  }
});
