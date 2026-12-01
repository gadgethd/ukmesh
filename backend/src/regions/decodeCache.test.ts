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
