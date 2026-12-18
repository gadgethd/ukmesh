import assert from 'node:assert/strict';
import { test } from 'node:test';
import { clearSiteConditionsCache, loadSiteConditions, openMeteoUrl } from './siteConditions.js';

test('weather requests and the reuse key use the same coarse public position', async () => {
  clearSiteConditionsCache();
  const calls: { url: URL; options?: RequestInit }[] = [];
  const fetchImpl: typeof fetch = async (url, options) => {
    calls.push({ url: new URL(String(url)), options });
    return Response.json({current: {temperature_2m: 5}});
  };
  try {
    await loadSiteConditions(54.97825, -1.61778, { fetchImpl });
    await loadSiteConditions(54.98192, -1.62121, { fetchImpl });
    assert.equal(calls.length, 1);
    const [{url, options}] = calls;
    assert.equal(url.searchParams.get('latitude'), '54.98');
    assert.equal(url.searchParams.get('longitude'), '-1.62');
    assert.equal(options?.credentials, 'omit');
    assert.equal(options?.referrerPolicy, 'no-referrer');
    assert.deepEqual(options?.headers, {accept:'application/json'});
    assert.equal(url.href, openMeteoUrl(54.98, -1.62));
    await loadSiteConditions(54.98600, -1.61778, { fetchImpl });
    assert.equal(calls.length, 2);
    assert.equal(calls[1].url.searchParams.get('latitude'), '54.99');
  } finally {
    clearSiteConditionsCache();
  }
});
