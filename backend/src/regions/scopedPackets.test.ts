import assert from 'node:assert/strict';
import test from 'node:test';
import type pg from 'pg';
import { holdScopedPackets, prepareScopedPacketSnapshot, readScopedPackets } from './scopedPackets.js';

const settings = { windowDays: 92, maxPackets: 2, autoPacketBitmap: false, statementTimeoutMs: 120_000 };
function source(bounds: { first: string; last: string; observations: number }[], batches: string[][]) {
  const calls: {text: string; values?: unknown[]}[] = [];
  const client = { query: async (query: pg.QueryConfig | string, args?: unknown[]) => {
    const {text, values} = typeof query === 'string' ? {text: query, values: args} : query;
    calls.push({text, values});
    if (text === 'SHOW enable_bitmapscan') return {rows: [{enable_bitmapscan: 'off'}]};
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

test('automatic bitmap planning applies only to grouped reads and restores before each checkpoint', async () => {
  const {client, calls} = source([{first: 'a', last: 'b', observations: 2},
    {first: 'd', last: 'd', observations: 1}], [['a'], ['d']]);
  await readScopedPackets(client, {...settings, autoPacketBitmap: true}, () => {}, () => {
    assert.equal(calls.at(-1)?.text, 'SET LOCAL enable_bitmapscan = off');
  });
  const sequence = calls.map(({text}) => {
    if (text.includes('AS observations FROM')) return 'boundary';
    if (text.startsWith('DECLARE')) return 'declare';
    if (text.startsWith('FETCH')) return 'fetch';
    if (text.startsWith('CLOSE')) return 'close';
    return text;
  }).filter(text => !text.startsWith('SELECT set_config'));
  const unit = ['boundary', 'SET LOCAL enable_bitmapscan = on', 'declare', 'fetch', 'close', 'SET LOCAL enable_bitmapscan = off'];
  assert.deepEqual(sequence, ['SHOW enable_bitmapscan', ...unit, ...unit]);
});

test('the held cursor applies the temp cap before declaring a single physical read', async () => {
  const calls: string[] = [];
  let large = true;
  const client = { query: async (query: string, args?: unknown[]) => {
    calls.push(query);
    if (query.includes(' AS large')) {
      assert.deepEqual(args, [92, 2]);
      return { rows: [{ large }] };
    }
    if (query.startsWith('DECLARE')) {
      assert.deepEqual(args, [92]);
      assert.match(query, /WHERE p.time > transaction_timestamp/);
      assert.doesNotMatch(query, /p.packet_hash BETWEEN/);
    }
    return { rows: [] };
  }} as unknown as pg.PoolClient;
  assert.equal(await holdScopedPackets(client, settings), 4_194_304);
  assert.match(calls.at(-1)!, /^DECLARE held_region_packets NO SCROLL CURSOR WITH HOLD/);
  assert.ok(calls.slice(0, -1).includes('SELECT ops.cap_region_cursor_temp()'));
  calls.length = 0;
  large = false;
  assert.equal(await holdScopedPackets(client, settings), undefined);
  assert.equal(calls.length, 1);
});

test('a spill-cap failure reloads metadata in the legacy reader snapshot before any row is decoded', async () => {
  const statements: string[] = [];
  let observedGeneration = 10;
  let failureCode = '53400';
  const client = { query: async (statement: string) => {
    statements.push(statement);
    if (statement.includes(' AS large')) return { rows: [{ large: true }] };
    if (statement === 'COMMIT') throw Object.assign(new Error('read failed'), { code: failureCode });
    return { rows: [] };
  }} as unknown as pg.PoolClient;
  const run = () => prepareScopedPacketSnapshot(client, { ...settings, autoPacketBitmap: true },
    async () => ({ generation: ++observedGeneration }));
  assert.deepEqual(await run(), { metadata: { generation: 12 } });
  assert.deepEqual(statements.slice(-3), ['COMMIT', 'ROLLBACK', 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY']);
  assert.equal(statements.filter(query => query.startsWith('DECLARE')).length, 1);
  failureCode = '57014';
  await assert.rejects(run(), { code: '57014' });
  assert.equal(observedGeneration, 13);
});
