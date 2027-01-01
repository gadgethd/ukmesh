import assert from 'node:assert/strict';
import test from 'node:test';
import { buildIncidents } from './analyzer.js';
import { DEFAULT_SPAM_MESSAGE_CONFIG as cfg } from './config.js';
import { ENCRYPTED_CHANNEL } from './encrypted.js';
import { normalizeMessage } from './normalize.js';
import type { MessageRecord } from './types.js';

function burst(n = 8): MessageRecord[] {
  return Array.from({ length: n }, (_, i) => ({
    id: 'packet-' + i, network: 'ukmesh', sender: '', text: '', norm: normalizeMessage(''),
    channelHash: 'AB', channelLabel: ENCRYPTED_CHANNEL, encryptedPattern: 'opaque-pattern',
    observedAt: i * 30000, observers: [{ observerId: String(i % 2), lat: 51, lon: -1 }],
  }));
}

test('encrypted bursts use regular status, timeline evidence and anonymous public fields', () => {
  const rows = burst();
  const [item] = buildIncidents(rows, 250000, cfg);
  assert.equal(item!.status, 'active');
  assert.equal(item!.incident.members.length, 8);
  assert.deepEqual(item!.publicJson.channels, [ENCRYPTED_CHANNEL]);
  assert.deepEqual(item!.publicJson.similarUsernames, []);
  assert.doesNotMatch(JSON.stringify(item!.publicJson), /opaque-pattern|packet-|\bAB\b/);
  assert.equal(buildIncidents(rows, 250000 + cfg.ongoingWindowMs, cfg)[0]!.status, 'closed');
});

test('relay copies, sparse repeats, one receiver, unrelated tails and separate networks do not qualify', () => {
  for (const rows of [
    Array(20).fill(burst()[0]), burst().map((m,i) => ({...m, observedAt: i * cfg.burstWindowMs})),
    burst().map(m => ({ ...m, observers: burst()[0]!.observers })),
    burst().map(m => ({ ...m, encryptedPattern: m.id })),
    burst().map((m,i) => ({ ...m, network: String(i%2) })),
    burst().map((m,i) => ({ ...m, channelHash: String(i%2) })),
  ]) assert.equal(buildIncidents(rows, 0, cfg).length, 0);
});

test('rotating patterns qualify without unrelated traffic extending activity', () => {
  const rows = burst(31).map((m, i) => ({ ...m, encryptedPattern: String(i % 5) }));
  rows[30]!.encryptedPattern = 'different';
  const [item] = buildIncidents(rows, 0, cfg);
  assert.equal(item!.incident.messageCount, 30);
  assert.equal(item!.incident.lastSeen, rows[29]!.observedAt);
});

test('late matching packets extend a burst without accepting a channel collision or a relay copy', () => {
  const rows = burst();
  const later = 18 * 60 * 60_000;
  const original = buildIncidents(rows, later, cfg)[0]!;
  assert.equal(original.status, 'closed');
  const [item] = buildIncidents([...rows,
    { ...rows[0]!, id: 'repeat', observedAt: later },
    { ...rows[1]!, id: 'collision', encryptedPattern: 'different', observedAt: later + 1000 },
    { ...rows[2]!, id: 'repeat', observedAt: later },
  ], later + 2000, cfg);
  assert.equal(item!.incident.key, original.incident.key);
  assert.equal(item!.incident.messageCount, 9);
  assert.equal(item!.incident.lastSeen, later);
  assert.equal(item!.status, 'active');
});
