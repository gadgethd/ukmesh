// Run only in a disposable, network-isolated health-check image.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { buildGroupTextEnvelope } from './test/support/build-meshcore-fixture.js';
import { server, ingestMqttMessage } from './server.js';

assert.equal(process.env.MESH_HEALTH_DISABLE_RUNTIME, 'true');
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
try {
  const base = 'http://127.0.0.1:' + server.address().port + '/tools/health-check/api';
  const bootstrap = await (await fetch(base + '/bootstrap')).json();
  assert.equal(bootstrap.testChannel.name, 'ukmeshtest');
  assert.equal(bootstrap.testChannel.hash, '89');
  assert.equal(bootstrap.websocket.path, '/tools/health-check/ws');
  const keys = ['A'.repeat(64), 'B'.repeat(64)];
  const created = await fetch(base + '/sessions', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ expectedObserverKeys: keys }),
  });
  assert.equal(created.status, 201);
  const session = await created.json();
  const result = async () => (await fetch(base + '/sessions/' + session.id)).json();
  function receive(tag) {
    const envelope = buildGroupTextEnvelope({
      secretHex: createHash('sha256').update(tag).digest('hex').slice(0, 32),
      sender: 'Fixture', message: session.code, timestamp: Math.floor(Date.now() / 1000),
    });
    for (const key of keys) {
      ingestMqttMessage('meshcore/TEST/' + key + '/packets', Buffer.from(JSON.stringify(envelope)));
    }
  }
  receive('#test');
  receive('#test2'); // Same one-byte channel ID as #ukmeshtest.
  assert.equal((await result()).receipts.length, 0);
  receive('#ukmeshtest');
  assert.equal((await result()).observedCount, 2);
  console.log('Two matching observers, no unrelated receipts');
} finally {
  server.close();
}
