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

test('readers at distinct cursors catch up while an older reader is backpressured', async () => {
  const policy = new PrivatePrefixCache();
  policy.replace(1, []);
  const starts = Array.from({ length: 13 }, (_, i) => String(i * 2));
  const query = (async (_sql: string, params: unknown[]) => {
    const cursor = String(params[0]);
    if (!starts.includes(cursor)) return { rows: [] };
    return { rows: [{ cursor: String(Number(cursor) + 1), expired: false,
      packet: { ts: 1, rxNodeId: 'AA'.repeat(32), network: 'ukmesh' } }] };
  }) as DatabaseQueryFn;
  const journal = createPacketJournal(query, async () => policy, async () => []);
  const received = new Map<string, string[]>();
  try {
    for (const start of starts) {
      journal.add(start, messages => {
        // Include more distinct cursors than fit in one scheduling turn.
        if (start === '0' && !received.has(starts.at(-1)!)) return false;
        const batch = received.get(start) ?? [];
        batch.push(...messages.map(message => message.cursor!));
        received.set(start, batch);
        return true;
      }, () => assert.fail('an active cursor was reset'));
    }
    for (let i = 0; i < 200 && received.size < starts.length; i++) await delay(25);
    assert.deepEqual(starts.map(start => received.get(start)), starts.map(start => [String(Number(start) + 1)]));
  } finally { await journal.close(); }
});

test('a privacy change during participant refresh replays the page under the new policy', async () => {
  const privateNode = 'BB'.repeat(32);
  const policy = new PrivatePrefixCache();
  policy.replace(1, []);
  const cursors: string[] = [];
  let refreshes = 0;
  const query = (async (_sql: string, params: unknown[]) => {
    const start = String(params[0]);
    cursors.push(start);
    if (start !== '0') return { rows: [] };
    return { rows: [privateNode, 'AA'.repeat(32)].map((rxNodeId, i) => ({
      cursor: String(i + 1), expired: false, packet: { ts: 1, network: 'ukmesh', rxNodeId },
    })) };
  }) as DatabaseQueryFn;
  const journal = createPacketJournal(query, async () => policy, async () => {
    if (++refreshes === 1) {
      policy.replace(2, [{ network: 'ukmesh', node_id: privateNode, prefix_size_bytes: 1, prefix: 'BB' }]);
    }
    return [];
  });
  const received: string[][] = [];
  try {
    journal.add('0', messages => {
      received.push(messages.map(message => message.cursor!));
      return true;
    }, () => assert.fail('a policy change does not expire the cursor'));
    for (let i = 0; i < 200 && !cursors.includes('2'); i++) await delay(25);
    assert.equal(refreshes, 2);
    assert.deepEqual(cursors.slice(0, 3), ['0', '0', '2']);
    assert.deepEqual(received, [['2']]);
  } finally { await journal.close(); }
});
