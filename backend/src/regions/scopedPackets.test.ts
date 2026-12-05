import assert from 'node:assert/strict';
import test from 'node:test';
import type pg from 'pg';
import { holdScopedPackets, readScopedPackets } from './scopedPackets.js';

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

test('chronological ranges include boundary ties once and apply the file cap before declaring a cursor', async () => {
  const calls: string[] = [];
  const start = '2026-08-01 01:00:00.111112+00', split = '2026-08-01 02:00:00.222223+00';
  const until = '2026-08-15 00:00:00+00';
  const bounds = [{ last: split, n: 2 }, { last: split, n: 1 }];
  const client = { query: async (query: string, args?: unknown[]) => {
    calls.push(query);
    if (query.includes(' AS through')) return { rows: [{ from: start, through: until }] };
    if (query.includes('AS bounded')) return { rows: [bounds.shift()] };
    if (query.startsWith('DECLARE')) {
      assert.deepEqual(args, [start, split, split, until]);
      assert.match(query, /WHERE p.time > \$1::timestamptz AND p.time < \$2::timestamptz/);
      assert.match(query, /WHERE p.time >= \$3::timestamptz AND p.time <= \$4::timestamptz/);
    }
    return { rows: [] };
  }} as unknown as pg.PoolClient;
  assert.equal(await holdScopedPackets(client, { ...settings, workMemKb: 16_384 }), 3);
  assert.match(calls.at(-1)!, /^DECLARE held_region_packets NO SCROLL CURSOR WITH HOLD/);
  assert.ok(calls.slice(0, -1).includes('SELECT ops.cap_region_cursor_temp()'));
  bounds.push({ last: split, n: 2 }, { last: split, n: 2 });
  calls.length = 0;
  assert.equal(await holdScopedPackets(client, { ...settings, workMemKb: 16_384 }), undefined);
  assert.ok(!calls.includes('SELECT ops.cap_region_cursor_temp()'));
});
