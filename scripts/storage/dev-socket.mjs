#!/usr/bin/env node
// Read active Dev traffic without publishing test packets. Keep event data in
// memory and use the existing reconnect verifier for both supported formats.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { verifyPublicReplay } from '../full-dev/qualification/socket-recovery.mjs';

const require = createRequire(new URL('../../backend/package.json', import.meta.url));
const { WebSocket } = require('ws');
const base = 'ws://127.0.0.1:3100';
const socket = new WebSocket(base + '/ws?network=ukmesh&packet_cursor=1', {
  origin: 'http://127.0.0.1:5173', handshakeTimeout: 5000,
});
const received = [];
let position;
let deadline;
try {
  await new Promise((resolve, reject) => {
    deadline = setTimeout(() => reject(new Error('active Dev replay required')), 60_000);
    socket.once('error', reject);
    socket.once('close', () => reject(new Error('Dev socket closed early')));
    socket.on('message', raw => {
      try {
        for (const line of raw.toString().split('\n').filter(Boolean)) {
          const frame = JSON.parse(line);
          if (frame.type !== 'packet' && frame.type !== 'initial_state') continue;
          assert.ok(typeof frame.cursor === 'string' && /^\d+$/.test(frame.cursor));
          if (frame.type === 'initial_state') {
            assert.ok(position === undefined);
          } else {
            assert.ok(position !== undefined && BigInt(frame.cursor) > position);
            assert.ok(typeof frame.data?.id === 'string' && frame.data.id.length > 0);
            received.push({id: frame.data.id, cursor: frame.cursor});
          }
          position = BigInt(frame.cursor);
          if (received.length >= 16) return resolve();
        }
      } catch {
        reject(new Error('invalid or unordered public packet stream'));
      }
    });
  });
} finally {
  clearTimeout(deadline);
  socket.terminate();
}
const previous = received.slice(0, 4);
const checks = await verifyPublicReplay(base, {
  cursor: previous.at(-1).cursor, previous, events: received.slice(4),
});
console.log(JSON.stringify({live: received.length, checks}));
