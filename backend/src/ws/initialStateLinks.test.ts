import assert from 'node:assert/strict';
import test from 'node:test';
import { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';
import { publicInitialViableLinks, selectInitialViableLinks } from './initialStateLinks.js';

test('initial viable links are capped to the most recent stable snapshot', () => {
  const links = [
    { id: 'old', last_observed: '2026-08-18T00:00:00Z', observed_count: 100, multibyte_observed_count: 10 },
    { id: 'new-low', last_observed: '2026-08-20T00:00:00Z', observed_count: 1, multibyte_observed_count: 0 },
    { id: 'new-high', last_observed: '2026-08-20T00:00:00Z', observed_count: 2, multibyte_observed_count: 1 },
  ];
  assert.deepEqual(
    selectInitialViableLinks(links, 2).map((link) => link.id),
    ['new-high', 'new-low'],
  );
  assert.deepEqual(links.map((link) => link.id), ['old', 'new-low', 'new-high']);
});

test('topology decisions match the pair policy in both scopes and expire with their generation', async () => {
  const a = 'a'.repeat(64), b = 'b'.repeat(64), c = 'c'.repeat(64);
  const pairs = [a, b, c].flatMap(node_a_id => [a, b, c].map(node_b_id => ({ node_a_id, node_b_id })));
  const zero = new PrivatePrefixCache(), signal = new AbortController().signal;
  assert.deepEqual(await publicInitialViableLinks(pairs, zero, signal), []);
  for (const network of ['test', 'teesside']) {
    const policy = new PrivatePrefixCache();
    policy.replace(1, [{ node_id: b, network, prefix: 'bb', prefix_size_bytes: 1 }]);
    const expected = pairs.filter(link => ['ukmesh', 'test'].every(scope => policy.classify({
      network: scope, rxNodeId: link.node_a_id, srcNodeId: link.node_b_id, pathHashes: null, pathHashSizeBytes: null,
    }).visibilityOk));
    assert.equal(expected.length, 4);
    assert.deepEqual(await publicInitialViableLinks(pairs, policy, signal), expected);
    policy.replace(2, []);
    assert.deepEqual(await publicInitialViableLinks(pairs, policy, signal), pairs);
  }
  await assert.rejects(publicInitialViableLinks(pairs, zero, AbortSignal.abort()), { name: 'AbortError' });
});
