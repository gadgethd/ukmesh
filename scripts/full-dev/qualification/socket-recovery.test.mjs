import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';
import { once } from 'node:events';
import { verifyPublicReplay } from './socket-recovery.mjs';

const require = createRequire(new URL('../../../backend/package.json', import.meta.url));
const { WebSocketServer } = require('ws');
const cursor = '9';
const events = [{ cursor: '10', id: 'first' }, { cursor: '12', id: 'second' }];

async function withSocketServer(pack, run) {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await once(server, 'listening');
  server.on('connection', (socket, request) => {
    const url = new URL(request.url, 'http://127.0.0.1');
    const format = url.searchParams.get('initial_state_format');
    const resume = { type: 'packet_resume', cursor: url.searchParams.get('cursor'), ...(format ? { format } : {}) };
    const frames = pack(events).map(event => ({ type: 'packet', cursor: event.cursor, data: { id: event.id } }));
    socket.send([resume, ...frames].map(JSON.stringify).join('\n'));
  });
  try {
    await run(`ws://127.0.0.1:${server.address().port}`);
  } finally {
    for (const socket of server.clients) socket.terminate();
    await new Promise(resolve => server.close(resolve));
  }
}

test('accounts for both websocket formats without exporting packet identities', async () => {
  await withSocketServer(packets => [packets[0], { cursor: '11', id: 'outside-probe' }, packets[1]], async url => {
    const result = await verifyPublicReplay(url, { cursor, events }, { settle: 5, timeout: 500 });
    assert.deepEqual(result, ['legacy', 'columns-v1'].map(format => ({
      format, received: 2, duplicates: 0, missing: 0, out_of_order: 0,
    })));
  });
});

test('a resumed connection rejects a packet delivered before its cursor', async () => {
  const previous = [{ cursor: '8', id: 'previous-publication' }];
  await withSocketServer(packets => [...previous, ...packets], async url => {
    await assert.rejects(verifyPublicReplay(url, { cursor, events, previous }, { settle: 5, timeout: 500 }),
      /incomplete or out of order/);
  });
});

for (const [name, pack] of [
  ['duplicate replay', packets => [...packets, packets[1]]],
  ['out-of-order replay', packets => [...packets].reverse()],
  ['missing delivery', packets => [packets[0]]],
]) {
  test(`rejects ${name}`, async () => {
    await withSocketServer(pack, async url => {
      await assert.rejects(verifyPublicReplay(url, { cursor, events }, { settle: 5, timeout: 100 }), /incomplete or out of order/);
    });
  });
}
