import test from 'node:test';
import assert from 'node:assert/strict';
import {ABOUT, EXAMPLES, about, cell, engineOf, look, size} from './static/data-queries.js';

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

test('the store follows the query, so a query never runs on the wrong store', () => {
  for (const [name, engine, text] of EXAMPLES) assert.equal(engineOf(text), engine, name);
  assert.equal(engineOf('  [{"$limit": 5}]'), 'mongodb');
  assert.equal(engineOf('SELECT count() FROM hospital.stay_events'), 'clickhouse');
  assert.equal(engineOf('SELECT * FROM lakehouse.gold.stays_daily'), 'trino');
  assert.equal(engineOf('SELECT 1'), 'trino');
});

test('every table says in a few words what it holds', () => {
  const tables = ['bronze.claims_raw', 'bronze.stay_events_raw', 'silver.stays', 'silver.stays_rejected', 'silver.stay_events',
    'silver.stay_events_rejected', 'gold.stays_daily', 'gold.stays_monthly', 'gold.stays_by_diagnosis', 'gold.stays_by_procedure',
    'gold.stays_by_hospital', 'gold.claims_quality', 'gold.code_names'].map(name => ({layer: name.split('.')[0], name}));
  for (const table of [...tables, {layer: 'clickhouse', name: 'hospital.stay_events'}, {layer: 'mongodb', name: 'stay_events'}]) {
    assert.ok(about(table) && about(table).length <= 60, table.name);
  }
  assert.equal(about({layer: 'gold', name: 'gold.something_new'}), '');
  assert.ok(Object.keys(ABOUT).length >= 15);
});
