import test from 'node:test';
import assert from 'node:assert/strict';
import {EXAMPLES, cell, look, size} from './static/data-queries.js';

test('the lake is asked through the catalog the read-only user may open', () => {
  for (const [name, engine, text] of EXAMPLES) {
    assert.doesNotMatch(text, /iceberg\./, name);
    if (engine === 'mongodb') assert.ok(Array.isArray(JSON.parse(text)), name);
    else assert.match(text, /^SELECT/, name);
  }
  assert.deepEqual(look({layer: 'gold', name: 'gold.stays_daily'}), ['trino', 'SELECT * FROM lakehouse.gold.stays_daily LIMIT 20']);
  assert.deepEqual(look({layer: 'clickhouse', name: 'hospital.stay_events'}), ['clickhouse', 'SELECT * FROM hospital.stay_events LIMIT 20']);
  assert.equal(look({layer: 'mongodb', name: 'stay_events'})[0], 'mongodb');
});

test('sizes and cells are readable', () => {
  assert.deepEqual([0, 2048, 5 * 1024 ** 2, 1.5 * 1024 ** 3].map(size), ['0 KB', '2 KB', '5 MB', '1.5 GB']);
  assert.deepEqual([null, 3, true, {a: [1]}].map(cell), ['–', '3', 'true', '{"a":[1]}']);
});
