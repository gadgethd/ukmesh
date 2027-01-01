'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { server } = require('./packets.cjs');

test('public packet lists require both projections and a stable privacy generation', async t => {
  const request = globalThis.fetch;
  const hash = 'abcd'.repeat(4);
  let generation = 1;
  let change = false;
  t.mock.method(globalThis, 'fetch', async url => {
    if (url.includes('/api/runtime-config')) return Response.json({privacyGeneration: generation});
    if (url.includes('/readyz')) return Response.json({generation, registryVersion: 'fixture'});
    if (url.includes('/api/v1/packets')) return Response.json({
      items: [hash, '0'.repeat(16)].map(packetHash => ({packetHash, routeType: 1, payloadType: 5})),
      hasMore: false,
    });
    if (change) generation++;
    return Response.json({packets: [{hash, route_type: 1, payload_type: 5, raw_hex: '1500abcd',
      observer_id: 'fixture', timestamp: '2026-01-01T00:00:00Z'}]});
  });
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(() => server.close());
  const url = 'http://127.0.0.1:' + server.address().port + '/beacon/api/v1/packets';
  const response = await request(url);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  assert.deepEqual((await response.json()).items.map(row => row.packetHash), [hash]);
  change = true;
  assert.equal((await request(url)).status, 503);
});
