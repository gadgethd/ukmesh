import assert from 'node:assert/strict';
import test from 'node:test';
import { readSnapshotWithRetry } from './snapshotRead.js';

const fresh = () => new AbortController().signal;

test('persistent pool checkout timeouts stop after three attempts', async () => {
  let calls = 0;
  const timeout = new Error('timeout exceeded when trying to connect');
  await assert.rejects(readSnapshotWithRetry(async () => { calls++; throw timeout; }, fresh()), timeout);
  assert.equal(calls, 3);
});

test('policy and statement failures are returned immediately', async () => {
  for (const message of ['WS_INITIAL_STATE_POLICY_CHANGED', 'WS_PUBLIC_AUTHORITY_UNAVAILABLE',
    'BOUNDED_TASK_QUEUE_FULL', 'canceling statement due to statement timeout']) {
    let calls = 0;
    const failure = new Error(message);
    await assert.rejects(readSnapshotWithRetry(async () => { calls++; throw failure; }, fresh()), failure);
    assert.equal(calls, 1);
  }
});

test('a disconnected reader stops waiting while another can finish the shared read', async () => {
  const controller = new AbortController();
  let finish!: (value: number) => void;
  const shared = new Promise<number>(resolve => { finish = resolve; });
  const left = readSnapshotWithRetry(() => shared, controller.signal);
  const right = readSnapshotWithRetry(() => shared, fresh());
  controller.abort();
  await assert.rejects(left, { name: 'AbortError' });
  finish(7);
  assert.equal(await right, 7);
});

test('disconnect during backoff prevents another checkout', async () => {
  const controller = new AbortController();
  let calls = 0;
  const reading = readSnapshotWithRetry(async () => {
    calls++;
    throw new Error('Connection terminated due to connection timeout');
  }, controller.signal);
  setImmediate(() => controller.abort());
  await assert.rejects(reading, { name: 'AbortError' });
  assert.equal(calls, 1);
});
