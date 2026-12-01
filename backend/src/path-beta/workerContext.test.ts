import assert from 'node:assert/strict';
import test from 'node:test';
import { createWorkerContextPreparation } from './workerContext.js';

test('one cold load survives repeated speculative admissions and retries after failure or expiry', async () => {
  const hot = new Set<string>(), calls: string[] = [], errors: unknown[] = [];
  let finish!: () => void, fail!: (e: Error) => void;
  const work = createWorkerContextPreparation(n => hot.has(n), async n => {
    calls.push(n);
    await new Promise<void>((resolve, reject) => { finish = resolve; fail = reject; });
    hot.add(n);
  }, error => { errors.push(error); });
  assert.equal(work.prepare('ukmesh'), true);
  const pending = work.inProgress('ukmesh');
  assert.equal(work.prepare('ukmesh'), true);
  assert.equal(work.prepare('test'), true);
  assert.equal(work.inProgress('test'), undefined);
  assert.equal(work.inProgress('ukmesh'), pending);
  finish(); await pending;
  assert.equal(work.prepare('ukmesh'), false);
  hot.clear();
  assert.equal(work.prepare('ukmesh'), true);
  const retry = work.inProgress('ukmesh'), error = new Error('read failed');
  fail(error); await retry;
  assert.deepEqual(errors, [error]);
  assert.equal(work.prepare('ukmesh'), true);
  assert.equal(work.inProgress('ukmesh'), undefined, 'an uncached failure backs off before retrying');
  assert.equal(work.prepare('test'), true);
  const other = work.inProgress('test'); finish(); await other;
  assert.deepEqual(calls, ['ukmesh', 'ukmesh', 'test']);
});

test('a verified miss refreshes a stale readiness hint outside packet deadlines', async () => {
  let loads = 0;
  let finish!: () => void;
  const work = createWorkerContextPreparation(() => true, () => {
    loads++;
    return new Promise<void>(resolve => { finish = resolve; });
  }, error => { throw error; });
  assert.equal(work.prepare('ukmesh'), false);
  assert.equal(work.prepare('ukmesh', true), true);
  assert.equal(work.prepare('ukmesh'), true);
  assert.equal(loads, 1);
  const pending = work.inProgress('ukmesh');
  finish();
  await pending;
  assert.equal(work.prepare('ukmesh'), false);
});
