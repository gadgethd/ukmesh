import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { cachedConditions, clearSiteConditionsCache, loadSiteConditions, openMeteoUrl } from './siteConditions.js';

const position = [54.97825, -1.61778] as const;

function forecast(t: TestContext) {
  const tab = { visibilityState: 'visible' };
  const site = new AbortController();
  const timers = new Map<number, AbortController>();
  Object.defineProperty(globalThis, 'document', { value: tab, configurable: true });
  t.after(() => {
    Reflect.deleteProperty(globalThis, 'document');
    clearSiteConditionsCache();
  });
  t.mock.method(AbortSignal, 'timeout', (ms: number) => {
    const timer = new AbortController();
    timers.set(ms, timer);
    return timer.signal;
  });
  function expire(ms: number) {
    const timer = timers.get(ms);
    assert.ok(timer);
    timer.abort(new DOMException('Timed out', 'TimeoutError'));
  }
  function load(fetchImpl: typeof fetch) {
    return loadSiteConditions(...position, { fetchImpl, signal: site.signal });
  }
  return { tab, site, timers, expire, load };
}

test('a stalled lookup recovers once in the same public cell, then reuses the successful result', async t => {
  const { load, expire } = forecast(t);
  let calls = 0;
  const fetchImpl: typeof fetch = async (url, options) => {
    assert.equal(url, openMeteoUrl(54.98, -1.62));
    assert.equal(options?.credentials, 'omit');
    assert.equal(options?.referrerPolicy, 'no-referrer');
    if (++calls === 1) expire(6_000);
    options?.signal?.throwIfAborted();
    return Response.json({ current: { temperature_2m: 6 } });
  };
  assert.equal((await load(fetchImpl)).temperatureC, 6);
  assert.equal((await load(fetchImpl)).temperatureC, 6);
  assert.equal(calls, 2);
});

for (const reason of ['hidden', 'superseded', 'deadline', 'changed during retry']) {
  test('weather lookup stops when ' + reason, async t => {
    const { tab, site, timers, expire, load } = forecast(t);
    let calls = 0;
    let deadline: AbortController | undefined;
    await assert.rejects(load(async (_, options) => {
      assert.ok(options?.signal);
      if (++calls === 1) {
        deadline = timers.get(11_000);
        if (reason === 'hidden') tab.visibilityState = 'hidden';
        expire(6_000);
        if (reason === 'superseded') site.abort();
      } else {
        assert.equal(timers.get(11_000), deadline);
        if (reason === 'deadline') expire(11_000);
        else site.abort();
      }
      options.signal.throwIfAborted();
      return Response.json({});
    }), /Timed out|aborted/i);
    assert.equal(calls, reason === 'hidden' || reason === 'superseded' ? 1 : 2);
    assert.equal(cachedConditions(...position), undefined);
  });
}

test('HTTP errors, malformed data and unrelated timeouts never trigger an automatic retry', async t => {
  const { load } = forecast(t);
  for (const status of [400, 429, 503, 200, 0]) {
    let calls = 0;
    await assert.rejects(load(async () => {
      calls++;
      if (!status) throw new DOMException('External timeout', 'TimeoutError');
      return new Response('invalid', { status });
    }));
    assert.equal(calls, 1);
    assert.equal(cachedConditions(...position), undefined);
  }
});
