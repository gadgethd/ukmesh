import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createApiHttpServer } from './httpServer.js';

test('the API gives delayed proxies extra time to retire an idle connection', { timeout: 10_000 }, async t => {
  let requests = 0;
  const server = createApiHttpServer((_request, response) => {
    requests++;
    response.setHeader('Content-Length', '2');
    response.end('ok');
  });
  server.listen(0, '127.0.0.1');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  const socket = createConnection(address.port, '127.0.0.1');
  t.after(() => { socket.destroy(); });
  await once(socket, 'connect');

  const read = async (connection: 'keep-alive' | 'close') => {
    socket.write(`GET / HTTP/1.1\r\nHost: localhost\r\nConnection: ${connection}\r\n\r\n`);
    let received = '';
    for await (const bytes of socket.iterator({ destroyOnReturn: false })) {
      received += String(bytes);
      if (received.endsWith('\r\n\r\nok')) break;
    }
    assert.match(received, /^HTTP\/1\.1 200 /);
    return received;
  };

  try {
    assert.match(await read('keep-alive'), /\r\nKeep-Alive: timeout=5\r\n/i);
    await delay(6_500);
    assert.equal(socket.destroyed, false);
    await read('close');
    assert.equal(requests, 2);
  } finally {
    socket.destroy();
  }
});
