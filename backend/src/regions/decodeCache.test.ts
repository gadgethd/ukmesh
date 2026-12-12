import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { createRegionDecodeCache } from './decodeCache.js';

test('worker children reuse exact classified inputs and recheck changed decoding inputs', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'region-decode-test-'));
  t.after(() => rm(directory, {recursive: true, force: true}));
  const file = join(directory, 'cache');
  const names = ['fixture-region'];
  let calls = 0;
  const decode = (raw: string) => { calls++; return raw === 'sample' ? names[0]! : null; };
  const first = createRegionDecodeCache(file, names, [], decode);
  assert.equal(first.resolve('sample'), names[0]);
  assert.equal(first.resolve('unattributed'), null);
  first.close();
  const second = createRegionDecodeCache(file, names, [], decode);
  assert.equal(second.resolve('sample'), names[0]);
  assert.equal(second.resolve('unattributed'), null);
  second.close();
  assert.equal(calls, 2);
  const db = new DatabaseSync(file);
  db.exec("UPDATE decoded SET signature=X'00'");
  db.close();
  const collision = createRegionDecodeCache(file, names, [], decode);
  assert.equal(collision.resolve('sample'), names[0]);
  collision.close();
  const changedNames = createRegionDecodeCache(file, ['other', ...names], [], decode);
  assert.equal(changedNames.resolve('sample'), names[0]);
  changedNames.close();
  const changedKeys = createRegionDecodeCache(file, ['other', ...names], ['test'], decode);
  assert.equal(changedKeys.resolve('sample'), names[0]);
  changedKeys.close();
  assert.equal(calls, 5);
});

test('decoding works without cache storage and preserves decoder errors', () => {
  for (const file of [undefined, '/dev/null/unavailable']) {
    const cache = createRegionDecodeCache(file, [], [], () => { throw new Error('fixture decode error'); });
    assert.throws(() => cache.resolve('sample'), /fixture decode error/);
    cache.close();
  }
});

test('two packets with the same low 19 digest bits survive reopening the cache', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'region-collision-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const file = join(directory, 'cache');
  const names = ['fixture-region'];
  const packets = ['collision-fixture-44', 'collision-fixture-2053'];
  const cold = createRegionDecodeCache(file, names, [], raw => raw === packets[0] ? names[0]! : null);
  for (const packet of packets) cold.resolve(packet);
  cold.close();
  const warm = createRegionDecodeCache(file, names, [], () => assert.fail('expected a cached decision'));
  assert.deepEqual(packets.map(packet => warm.resolve(packet)), [names[0], null]);
  warm.close();
});

test('a full cache makes room within its row and file limits', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'region-capacity-test-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const file = join(directory, 'cache');
  const limit = 1 << 19;
  const names = ['fixture-region'];
  createRegionDecodeCache(file, names, [], () => null).close();
  const seed = new DatabaseSync(file);
  seed.exec(`WITH RECURSIVE slots(n) AS (VALUES (0) UNION ALL SELECT n+1 FROM slots WHERE n+1 < ${limit})
    INSERT INTO decoded(slot, signature, region) SELECT n, X'00', 0 FROM slots`);
  seed.close();
  const cache = createRegionDecodeCache(file, names, [], () => names[0]!);
  assert.equal(cache.resolve('capacity-fixture'), names[0]);
  cache.close();
  const stored = new DatabaseSync(file);
  try {
    const size = Number(stored.prepare('SELECT count(*) AS n FROM decoded').get()!.n);
    assert.ok(size <= limit && size >= limit - 256);
    assert.ok(Number(stored.prepare('PRAGMA page_count').get()!.page_count) <= 8192);
  } finally { stored.close(); }
  const reopened = createRegionDecodeCache(file, names, [], () => assert.fail('expected a cached decision'));
  assert.equal(reopened.resolve('capacity-fixture'), names[0]);
  reopened.close();
});
