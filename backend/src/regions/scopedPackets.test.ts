import assert from 'node:assert/strict';
import test from 'node:test';
import type pg from 'pg';
import { readScopedPackets } from './scopedPackets.js';

const settings = { windowDays: 92, maxPackets: 2, statementTimeoutMs: 120_000 };
function source(bounds: { first: string; last: string; observations: number }[], batches: string[][]) {
  const calls: {text: string; values?: unknown[]}[] = [];
  const client = { query: async (query: pg.QueryConfig | string, args?: unknown[]) => {
    const {text, values} = typeof query === 'string' ? {text: query, values: args} : query;
    calls.push({text, values});
    if (text.includes('AS observations FROM')) return { rows: [bounds.shift()].filter(Boolean) };
    if (text.startsWith('FETCH')) return {rows: (batches.shift() ?? []).map(packet_hash => ({packet_hash}))};
    return {rows: []};
  }} as unknown as pg.PoolClient;
  return {client, calls};
}

test('units advance on the last indexed hash even if all observations in that range are private', async () => {
  const {client, calls} = source([{first: '', last: 'a', observations: 2},
    {first: 'b', last: 'b', observations: 2}, {first: 'z', last: 'z', observations: 1}],
    [['', 'a'], [], ['z']]);
  const visits: string[] = [], units: number[] = [];
  assert.equal(await readScopedPackets(client, settings, row => visits.push(row.packet_hash), unit => { units.push(unit); }), 3);
  assert.deepEqual(visits, ['', 'a', 'z']);
  assert.deepEqual(units, [1, 2, 3]);
  assert.deepEqual(calls.filter(x => x.text.includes('AS observations FROM')).map(x => x.values),
    [[92, 2], [92, 2, 'a'], [92, 2, 'b']]);
  assert.deepEqual(calls.filter(x => x.text.startsWith('DECLARE')).map(x => x.values),
    [[92, '', 'a'], [92, 'b', 'b'], [92, 'z', 'z']]);
});
test('an incomplete unit never signals progress', async () => {
  const {client} = source([{first: 'a', last: 'b', observations: 1}], [['a', 'b']]);
  await assert.rejects(readScopedPackets(client, settings, () => assert.fail(), () => assert.fail()), /PACKET_CAPACITY/);
});
test('processing errors escape before unit completion', async () => {
  const {client} = source([{first: 'a', last: 'b', observations: 2}], [['a','b']]);
  await assert.rejects(readScopedPackets(client, settings, () => {throw new Error('interrupted');}, () => assert.fail()), /interrupted/);
});
