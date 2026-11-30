import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import type { DatabaseQueryFn } from '../db/contracts.js';
import { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';
import { createPacketJournal, validPacketCursor } from './packetJournal.js';

test('packet cursors cover PostgreSQL bigint without rounding', () => {
  for (const cursor of ['0', '9007199254740993', '9223372036854775807']) assert.ok(validPacketCursor(cursor));
  for (const cursor of ['01', '-1', '', '1.2', '9223372036854775808']) assert.equal(validPacketCursor(cursor), false);
});

test('database and policy interruptions and a slow client replay from the last delivered cursor', async () => {
  const publicNode = 'AA'.repeat(32), privateNode = 'BB'.repeat(32);
  const snapshots: string[] = [];
  let reads = 0, checks = 0, attempts = 0;
  const query = (async (_sql: string, params: unknown[]) => {
    snapshots.push(String(params[0]));
    if (!reads++) throw new Error('database offline');
    if (params[0] !== '1') return { rows: [] };
    return { rows: [publicNode, privateNode, publicNode].map((rxNodeId, i) => ({
      cursor: String(i + 2), packet: { rxNodeId, network: 'ukmesh', packetHash: String(i), ts: 1 },
    })) };
  }) as DatabaseQueryFn;
  const policy = new PrivatePrefixCache();
  policy.replace(1, [{ network: 'ukmesh', node_id: privateNode, prefix_size_bytes: 1, prefix: 'BB' }]);
  const journal = createPacketJournal(query, async () => checks++ ? policy : null, async () => []);
  const delivered: string[] = [];
  try {
    journal.add('1', messages => {
      if (!attempts++) return false;
      delivered.push(...messages.map(m => m.cursor!));
      return true;
    }, () => assert.fail('unexpected reset'));
    for (let i = 0; i < 100 && !snapshots.includes('4'); i++) await delay(25);
    assert.deepEqual(delivered, ['2', '4']);
    assert.deepEqual(snapshots.slice(0,5), ['1', '1', '1', '1', '4']);
  } finally { await journal.close(); }
});

test('compaction during a connection requests a fresh snapshot without advancing the cursor', async () => {
  let reset!: () => void;
  const expired = new Promise<void>(resolve => { reset = resolve; });
  const query = (async () => ({ rows: [{ cursor: '12', expired: true, packet: null }] })) as DatabaseQueryFn;
  const journal = createPacketJournal(query, async () => null, async () => []);
  try {
    journal.add('5', () => assert.fail('expired range cannot be delivered'), reset);
    await Promise.race([expired, delay(500).then(() => { throw new Error('missing cursor reset'); })]);
  } finally { await journal.close(); }
});
