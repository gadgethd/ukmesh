import assert from 'node:assert/strict';
import test from 'node:test';
import { buildPacketBatchInput } from './packetInput.js';
import type { PacketBatchInput } from './packetBatch.js';

// These cases exercise collection of several concurrent rows. Select that
// supported mode explicitly; the serial MQTT default is immediate flush.
const originalFlushMs = process.env['MQTT_INGEST_FLUSH_MS'];
process.env['MQTT_INGEST_FLUSH_MS'] = '10';
const { configurePacketBatch, enqueuePacket, flush, persistEntriesCore } = await import('./packetBatch.js');
if (originalFlushMs === undefined) delete process.env['MQTT_INGEST_FLUSH_MS'];
else process.env['MQTT_INGEST_FLUSH_MS'] = originalFlushMs;

test('a server statement timeout retries the same writer inputs ahead of later admissions', async () => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const attempts: string[][] = [];
  const query = async (sql: string, params: unknown[] = []) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '7', prefixes: [] }] };
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    if (!params.length) return { rows: [] };
    const hashes = params.filter((_, index) => index % 35 === 3).map(String);
    attempts.push(hashes);
    if (attempts.length === 1) {
      entered.resolve();
      await release.promise;
      throw Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' });
    }
    return { rows: hashes.map((_, row_id) => ({ row_id, is_private: false, visibility_ok: true, prefix_cache_fresh: true })) };
  };
  configurePacketBatch(query, async work => work(query));
  const submit = (packetHash: string) => enqueuePacket(buildPacketBatchInput({
    packetHash, rawHex: '00', packetType: 7, topic: 'meshcore/ZZZ/fixture/packets', network: 'ukmesh',
  }));
  const first = submit('first');
  const draining = flush();
  await entered.promise;
  const next = submit('second');
  const final = submit('third');
  release.resolve();
  await Promise.all([draining, first, next, final]);
  assert.deepEqual(attempts, [['first'], ['first'], ['second', 'third']]);
});

test('frame protocol fields flow through packet batch input', () => {
  const input = buildPacketBatchInput({
    packetHash: 'frame-fields-test', rawHex: '00', packetType: 7,
    topic: 'meshcore/ZZZ/fixture/packets', network: 'ukmesh',
    frameDestHash: '30', frameSourceHash: '70', frameSenderPublicKey: 'A'.repeat(64),
    framePayloadVersion: 0, frameCiphertextBytes: 16,
  });
  assert.equal(input.frameDestHash, '30');
  assert.equal(input.frameSourceHash, '70');
  assert.equal(input.frameSenderPublicKey, 'A'.repeat(64));
  assert.equal(input.framePayloadVersion, 0);
  assert.equal(input.frameCiphertextBytes, 16);
});

test('explicit PostgreSQL cancellation is returned to the caller', async () => {
  const { isRetryableDatabaseError } = await import('./packetBatch.js');
  assert.equal(isRetryableDatabaseError(Object.assign(new Error('canceling statement due to user request'), { code: '57014' })), false);
});

test('one failed flush reports one diagnostic while later packets are queued', async t => {
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  let statements = 0;
  const diagnostic = t.mock.method(console, 'error', () => {});
  const query = async (sql: string, params: unknown[] = []) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '7', prefixes: [] }] };
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    if (!params.length) return { rows: [] };
    if (++statements === 1) {
      entered.resolve();
      await release.promise;
      throw new Error('fixture write failed');
    }
    return { rows: Array.from({ length: params.length / 35 }, (_, row_id) => ({
      row_id, is_private: false, visibility_ok: true, prefix_cache_fresh: true,
    })) };
  };
  configurePacketBatch(query, async work => work(query));
  const submit = (n: number) => enqueuePacket(buildPacketBatchInput({
    packetHash: 'queued-' + n, rawHex: '00', topic: 'meshcore/ZZZ/fixture/packets', network: 'ukmesh',
  }));
  const first = Promise.allSettled(Array.from({ length: 50 }, (_, n) => submit(n)));
  await entered.promise;
  const later = Promise.all(Array.from({ length: 60 }, (_, n) => submit(n + 50)));
  release.resolve();
  assert.equal((await first).filter(v => v.status === 'rejected').length, 50);
  await new Promise(resolve => setImmediate(resolve));
  await flush();
  assert.equal((await later).length, 60);
  assert.equal(diagnostic.mock.calls.filter(call => call.arguments[0] === '[db] packet batch flush failed').length, 1);
});

test('common row counts reuse bounded statements and multi-row retries stay unnamed', async () => {
  const hints: (string | undefined)[] = [];
  const query = async (text: string, params: unknown[] = [], _signal?: AbortSignal, hint?: string) => {
    if (text.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '7', prefixes: [] }] };
    if (text.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    if (params.length) hints.push(hint);
    return { rows: Array.from({ length: params.length / 35 }, (_, row_id) => ({ row_id,
      is_private: false, visibility_ok: true, prefix_cache_fresh: true })) };
  };
  const entry = { input: buildPacketBatchInput({ packetHash: 'prepared-fixture', packetType: 3, topic: 'meshcore/LHR/fixture/packets', rawHex: '00' }) };
  const transaction = async <T>(work: (execute: typeof query) => Promise<T>) => work(query);
  await persistEntriesCore([entry], query, false, transaction);
  await persistEntriesCore([entry], query, true, transaction);
  await persistEntriesCore([entry, entry], query, false, transaction);
  await persistEntriesCore([entry, entry], query, true, transaction);
  await persistEntriesCore(Array(8).fill(entry), query, false, transaction);
  await persistEntriesCore(Array(9).fill(entry), query, false, transaction);
  assert.deepEqual(hints, ['packet_batch_single_v1', 'packet_batch_single_idempotent_v1', 'packet_batch_2_v1',
    undefined, 'packet_batch_8_v1', undefined]);
});

test('a poison row cannot reject the valid packet sharing its transaction', async () => {
  const query = async (sql: string, params: unknown[] = []) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '7', prefixes: [] }] };
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    const count = params.length / 35;
    for (let index = 0; index < count; index++) {
      if (params[index * 35 + 9] === 5.5) throw Object.assign(new Error('invalid integer'), { code: '22P02' });
    }
    return { rows: Array.from({ length: count }, (_, row_id) => ({ row_id, is_private: false, visibility_ok: true, prefix_cache_fresh: true })) };
  };
  configurePacketBatch(query, async (work) => work(query));
  const make = (packetHash: string, packetType: number) => buildPacketBatchInput({ packetHash, packetType,
    topic: 'meshcore/LHR/fixture/packets', rawHex: '01' });
  const valid = enqueuePacket(make('valid-neighbour', 5));
  const invalid = enqueuePacket(make('poison', 5.5));
  const rejected = assert.rejects(invalid, /invalid integer/);
  await flush();
  assert.equal((await valid).visibilityOk, true);
  await rejected;
});

test('packet batches retry transient database failures without losing the pending row', async () => {
  let attempts = 0;
  const mutationParameters: unknown[][] = [];
  const query = async (text: string, params: unknown[] = []) => {
    if (text.includes('jsonb_agg(jsonb_build_object')) {
      return { rows: [{ generation: '7', prefixes: [] }] };
    }
    if (text.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    if (!params.length) return { rows: [] };
    mutationParameters.push(params);
    attempts += 1;
    if (attempts < 3) {
      throw new Error('the database system is not yet accepting connections');
    }
    return {
      rows: [{
        row_id: 0,
        is_private: false,
        visibility_ok: true,
        prefix_cache_fresh: true, lock_ok: true,
      }],
    };
  };
  configurePacketBatch(query, async (work) => work(query));

  const packet: PacketBatchInput = {
    time: new Date('2026-08-06T01:00:00.000Z'),
    packetHash: 'retry-test-packet',
    rxNodeId: 'A'.repeat(64),
    srcNodeId: 'B'.repeat(64),
    topic: `meshcore/EMA/${'A'.repeat(64)}/packets`,
    topicPrefix: 'meshcore',
    iata: 'EMA',
    packetType: 5,
    routeType: 0,
    hopCount: 1,
    rssi: -80,
    snr: 5,
    payloadJson: JSON.stringify({ test: true }),
    companionSender: null,
    rawHex: '00',
    advertCount: null,
    pathHashes: null,
    pathHashSizeBytes: null,
    network: 'ukmesh',
    transportCodes: null,
    regionScope: null,
  };

  const resultPromise = enqueuePacket(packet);
  await flush();

  assert.deepEqual(await resultPromise, {
    isPrivate: false,
    visibilityOk: true,
  });
  assert.equal(attempts, 3);
  assert.deepEqual(mutationParameters[1], mutationParameters[0]);
  assert.deepEqual(mutationParameters[2], mutationParameters[0], 'every retry preserves the admitted observation');
});

test('F03 batch arbitration retains distinct same-hash paths at one hop count', async () => {
  let batchSql = '';
  let batchParams: unknown[] = [];
  const query = async (sql: string, params?: unknown[]) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) {
      return { rows: [{ generation: '7', prefixes: [] }] };
    }
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    batchSql = sql;
    batchParams = params ?? [];
    return { rows: [0, 1].map((row_id) => ({
      row_id, is_private: false, visibility_ok: true, prefix_cache_fresh: true,
      lock_ok: true,
    })) };
  };
  configurePacketBatch(query, async (work) => work(query));
  const base: PacketBatchInput = {
    time: new Date('2026-08-06T01:00:00.000Z'), packetHash: 'same-hash',
    rxNodeId: 'A'.repeat(64), srcNodeId: 'B'.repeat(64),
    topic: `meshcore/EMA/${'A'.repeat(64)}/packets`, topicPrefix: 'meshcore',
    iata: 'EMA', packetType: 5, routeType: 0, hopCount: 2,
    rssi: -80, snr: 5, payloadJson: JSON.stringify({ direction: 'rx' }),
    companionSender: null, rawHex: '00', advertCount: null,
    pathHashes: ['ABCD'], pathHashSizeBytes: 2, network: 'ukmesh',
    transportCodes: null, regionScope: null,
  };
  const first = enqueuePacket(base);
  const second = enqueuePacket({ ...base, pathHashes: ['EF01'] });
  await flush();
  await Promise.all([first, second]);
  assert.match(batchSql, /incoming/);
  assert.equal(batchParams.length, 70);
});

test('F02 refuses a contended writer before any mutation and gates the hourly predicate', async () => {
  const statements: string[] = [];
  let transactionStarted = false;
  const query = async (sql: string) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) {
      return { rows: [{ generation: '7', prefixes: [] }] };
    }
    assert.equal(transactionStarted, true);
    statements.push(sql);
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: false }] };
    return { rows: [{ row_id: 0, is_private: false, visibility_ok: true, prefix_cache_fresh: true }] };
  };
  configurePacketBatch(query, async (work) => {
    transactionStarted = true;
    try { return await work(query); } finally { transactionStarted = false; }
  });
  const packet: PacketBatchInput = {
    time: new Date('2026-08-06T01:00:00.000Z'), packetHash: 'f02-refused',
    rxNodeId: 'A'.repeat(64), srcNodeId: 'B'.repeat(64),
    topic: `meshcore/EMA/${'A'.repeat(64)}/packets`, topicPrefix: 'meshcore',
    iata: 'EMA', packetType: 5, routeType: 0, hopCount: 1,
    rssi: -80, snr: 5, payloadJson: '{}', companionSender: null,
    rawHex: '00', advertCount: null, pathHashes: null,
    pathHashSizeBytes: null, network: 'ukmesh', transportCodes: null, regionScope: null,
  };
  const result = enqueuePacket(packet);
  await assert.rejects(flush(), /PACKET_BATCH_LOCK_BUSY/);
  await assert.rejects(result, /PACKET_BATCH_LOCK_BUSY/);
  assert.equal(statements.length, 7, 'each retry acquires only the lock');
  assert.ok(statements.every((sql) => sql.includes('pg_try_advisory_xact_lock')),
    'lock refusal never reaches a mutation statement');

  statements.length = 0;
  configurePacketBatch(async (sql) => {
    if (sql.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '7', prefixes: [] }] };
    statements.push(sql);
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    return { rows: [{ row_id: 0, is_private: false, visibility_ok: true, prefix_cache_fresh: true }] };
  }, async (work) => work(async (sql) => {
    statements.push(sql);
    if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
    return { rows: [{ row_id: 0, is_private: false, visibility_ok: true, prefix_cache_fresh: true }] };
  }));
  const accepted = enqueuePacket(packet);
  await flush();
  await accepted;
  assert.match(statements[0]!, /pg_try_advisory_xact_lock/);
  const mutation = statements.find(sql => sql.includes('WITH current_visibility AS MATERIALIZED'))!;
  assert.doesNotMatch(mutation, /locked AS MATERIALIZED/);
  assert.match(mutation, /WHERE \(network = 'test'\s+OR topic_prefix <> 'meshcore-test'\)/);
});

test('the default immediate flush rejects a failed packet without an unhandled process failure', async () => {
  const { spawnSync } = await import('node:child_process');
  const environment = { ...process.env };
  delete environment['MQTT_INGEST_FLUSH_MS'];
  const child = spawnSync(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', `
    import assert from 'node:assert/strict';
    import { configurePacketBatch, enqueuePacket } from './src/db/packetBatch.ts';
    import { buildPacketBatchInput } from './src/db/packetInput.ts';
    const query = async (sql) => {
      if (sql.includes('jsonb_agg(jsonb_build_object')) return { rows: [{ generation: '1', prefixes: [] }] };
      if (sql.includes('pg_try_advisory_xact_lock')) return { rows: [{ ok: true }] };
      throw Object.assign(new Error('permanent packet data failure'), { code: '22003' });
    };
    configurePacketBatch(query, (work) => work(query));
    await assert.rejects(enqueuePacket(buildPacketBatchInput({ packetHash: 'poison', packetType: 3,
      topic: 'meshcore/LHR/fixture/packets', rawHex: '00' })), /permanent packet data failure/);
    await new Promise((resolve) => setTimeout(resolve, 30));
  `], { encoding: 'utf8', env: environment, timeout: 10_000 });
  assert.equal(child.status, 0, child.stderr);
});
