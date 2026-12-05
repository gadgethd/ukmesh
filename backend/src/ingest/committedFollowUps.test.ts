import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate, setTimeout } from 'node:timers/promises';
import { createCommittedFollowUps, type PostPersistFollowUpArgs } from './committedFollowUps.js';
import { postPersistDroppedTotal, postPersistInFlightGauge } from '../metrics/ingest.js';

const input: PostPersistFollowUpArgs = { finalHash: 'owned-followup', decodedPathHashSizeBytes: 2,
  path: ['AABB', 'BBCC', 'CCDD', 'DDEE', 'EEFF', 'FFAA'], decodedRouteType: 0,
  network: 'ukmesh', resolvedPacketType: 4 };

test('durable and RAM commit callers share the same bounded followup capacity and drain', async t => {
  t.mock.method(Date, 'now', () => 1_800_000_000_000);
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  let queries = 0;
  const notices: string[] = [];
  const service = createCommittedFollowUps({
    query: async () => { queries++; await gate; return { rows: [] }; },
    observePath: ({ packetHash }) => notices.push(packetHash),
    emitNodeUpsert: () => undefined,
  });
  t.after(async () => { release(); await service.close(); });
  const before = (await postPersistDroppedTotal.get()).values[0]!.value;
  for (let index = 0; index < 65; index++) service.schedule({ ...input, finalHash: 'owned-' + index });
  assert.equal(queries, 0);
  assert.equal(notices.length, 65, 'cache invalidation is independent of the lookup bound');
  assert.equal((await postPersistDroppedTotal.get()).values[0]!.value - before, 1);
  let drained = false;
  const closing = service.close().then(() => { drained = true; });
  await setImmediate(); assert.equal(drained, false);
  assert.equal(queries, 1);
  release(); await closing;
  service.schedule(input);
  assert.equal(queries, 1);
  assert.equal((await postPersistInFlightGauge.get()).values[0]!.value, 0);
});

test('relay hints batch by network and width, retaining each prefix timestamp and every path notice', async t => {
  const epoch = 1_800_000_000_000;
  let now = epoch;
  t.mock.method(Date, 'now', () => now);
  const reads: Array<{ network: string; hashes: unknown; time: unknown }> = [];
  const notices: string[] = [];
  const followUps = createCommittedFollowUps({
    query: async (sql, params) => {
      reads.push({ network: sql.includes("n.network = 'test'") ? 'test' : 'ukmesh', hashes: params?.[0], time: params?.[1] });
      return { rows: [] };
    },
    observePath: ({ packetHash }) => notices.push(packetHash),
    emitNodeUpsert: () => undefined,
  });
  followUps.schedule({ ...input, path: ['AABB'] });
  followUps.schedule({ ...input, path: ['AABB', 'CCDD'], decodedRouteType: 1 });
  followUps.schedule({ ...input, path: ['AABB'], network: 'test' });
  followUps.schedule({ ...input, path: ['AABBCC'], decodedPathHashSizeBytes: 3 });
  followUps.schedule({ ...input, path: ['FFFF'], decodedRouteType: 2 });
  now++;
  followUps.schedule({ ...input, path: ['AABB'] });
  now = epoch - 1;
  followUps.schedule({ ...input, path: [' aabb '] });
  await followUps.close();
  assert.equal(notices.length, 7);
  const time = new Date(epoch).toISOString();
  assert.deepEqual(reads, [
    { network: 'ukmesh', hashes: ['AABB', 'CCDD'], time: [new Date(epoch + 1).toISOString(), time] },
    { network: 'test', hashes: ['AABB'], time: [time] },
    { network: 'ukmesh', hashes: ['AABBCC'], time: [time] },
  ]);
});

test('queued relay updates use one pool slot and drain arrivals during an active lookup', async t => {
  let now = 1_800_000_000_000;
  t.mock.method(Date, 'now', () => now);
  let release!: () => void;
  const firstLookup = new Promise<void>(resolve => { release = resolve; });
  const calls: unknown[] = [];
  let concurrent = 0;
  let maximum = 0;
  const followUps = createCommittedFollowUps({
    query: async (_sql, params) => {
      calls.push(params?.[0]);
      maximum = Math.max(maximum, ++concurrent);
      try {
        if (calls.length === 1) await firstLookup;
        return { rows: [] };
      } finally { concurrent--; }
    },
    emitNodeUpsert: () => undefined,
  });
  t.after(async () => { release(); await followUps.close(); });
  followUps.schedule({ ...input, path: ['AAAA'] });
  await setTimeout(130);
  assert.deepEqual(calls, [['AAAA']]);
  now++;
  followUps.schedule({ ...input, path: ['BBBB'] });
  await setImmediate();
  followUps.schedule({ ...input, path: ['CCCC'] });
  const closing = followUps.close();
  await setImmediate();
  assert.deepEqual(calls, [['AAAA']]);
  release();
  await closing;
  assert.equal(maximum, 1);
  assert.deepEqual(calls, [['AAAA'], ['BBBB', 'CCCC']]);
  assert.equal((await postPersistInFlightGauge.get()).values[0]!.value, 0);
});
