import assert from 'node:assert/strict';
import test from 'node:test';
import { parseReaderFailure, runScheduledReadBursts, summarizeSoakReadLatency } from './soakReadSchedule.js';

test('overdue bursts retain every ordinal and the original phase of the schedule', async () => {
  let now = 300, active = 0;
  const starts: number[][] = [];
  await runScheduledReadBursts(now, 5, 5, async ordinal => {
    assert.equal(active++, 0);
    starts.push([ordinal, now]);
    now += ordinal === 1 ? 13 : 1;
    active--;
  }, new AbortController().signal, {now: () => now, pause: async ms => { now += ms; }});
  assert.deepEqual(starts, [[1, 300], [2, 313], [3, 314], [4, 315], [5, 320]]);
});

test('aborting during an active burst stops before starting any overdue work', async () => {
  const controller = new AbortController(), ordinals: number[] = [];
  await assert.rejects(runScheduledReadBursts(0, 1, 10, async ordinal => {
    ordinals.push(ordinal); controller.abort();
  }, controller.signal), {name: 'AbortError'});
  assert.deepEqual(ordinals, [1]);
});

test('partial read receipts preserve route latency and HTTP and response failures', () => {
  const map = { name: 'map', status: 200, failureKind: null, burstOrdinal: 1 };
  assert.deepEqual(summarizeSoakReadLatency([]), []);
  assert.deepEqual(summarizeSoakReadLatency([
    { ...map, ms: 15 }, { ...map, name: 'history', status: 503, ms: 40 },
    { ...map, ms: 10 }, { ...map, ms: 120, failureKind: 'invalid-json', burstOrdinal: 3 },
    { ...map, name: 'feed', ms: 12 },
  ]), [
    { name: 'map', requests: 3, failures: 1, firstFailure: { burstOrdinal: 3, status: 200, kind: 'invalid-json' }, p50Ms: 15, p95Ms: 120, p99Ms: 120 },
    { name: 'history', requests: 1, failures: 1, firstFailure: { burstOrdinal: 1, status: 503, kind: 'http-status' }, p50Ms: 40, p95Ms: 40, p99Ms: 40 },
    { name: 'feed', requests: 1, failures: 0, p50Ms: 12, p95Ms: 12, p99Ms: 12 },
  ]);
});

test('later failures increment the count without disclosing diagnostic text', () => {
  const read = { name: 'feed', ms: 10, status: 0, failureKind: 'unstructured diagnostic', burstOrdinal: 17 };
  const [row] = summarizeSoakReadLatency([read, { ...read, burstOrdinal: 18, failureKind: 'timeout' }]);
  assert.equal(row?.failures, 2);
  assert.deepEqual(row?.firstFailure, { burstOrdinal: 17, status: 0, kind: 'other' });
});

test('propagates only the known transport failure codes into aggregate receipts', () => {
  for (const kind of ['reset-reused-socket', 'reset-new-socket', 'connection-refused', 'timeout', 'connection']) {
    const failureKind = parseReaderFailure(kind);
    assert.strictEqual(failureKind, kind);
    const [route] = summarizeSoakReadLatency([{name: 'map', ms: 5, status: 502, failureKind: failureKind ?? null, burstOrdinal: 1}]);
    assert.equal(route?.firstFailure?.kind, kind);
    assert.equal(route?.failures, 1);
  }
  for (const value of [undefined, ['connection'], 'unexpected diagnostic', 'http-status']) {
    assert.equal(parseReaderFailure(value), undefined);
  }
});
