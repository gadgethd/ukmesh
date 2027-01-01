import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtempSync, rmSync, writeFileSync, appendFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_PUBLIC_CHANNEL_CONFIG, type PublicChannelConfig } from './publicChannelConfig.js';
import { PublicChannelStore } from './publicChannelStore.js';
import { normalizeChannelEntry, type RawListEntry } from './publicChannelLists.js';

function testConfig(dir: string, overrides: Partial<PublicChannelConfig> = {}): PublicChannelConfig {
  return {
    ...DEFAULT_PUBLIC_CHANNEL_CONFIG,
    dbPath: join(dir, 'public-channels.sqlite'),
    includePublishedRegistry: false,
    legacyHashtags: '',
    publishedLists: [],
    operatorLists: [],
    syncCandidateLimit: 64,
    workerCpuSliceMs: 1_000,
    workerMaxRowsPerSlice: 100,
    ...overrides,
  };
}

function tempDir(t: { after: (fn: () => void) => void }): string {
  const dir = mkdtempSync(join(tmpdir(), 'spam-public-channel-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

const secretA = 'aa'.repeat(16);
const secretB = 'bb'.repeat(16);
const secretC = 'cc'.repeat(16);

test('separate SQLite database imports published and operator lists with provenance and renaming rules', (t) => {
  const dir = tempDir(t);
  const store = new PublicChannelStore(testConfig(dir));
  t.after(() => store.close());

  const first = store.importSource('published:test', 'published', [
    { name: '#shared', secretHex: secretA },
    { name: '#published-only', secretHex: secretB },
  ]);
  assert.equal(first.entries, 2);
  assert.equal(first.changed, true);
  assert.equal(store.stats().channels, 2);
  assert.equal(store.stats().sources, 1);

  const second = store.importSource('operator:test', 'operator', [
    { name: '#shared-operator', secretHex: secretA },
    { name: '#operator-only', secretHex: secretC },
  ]);
  assert.equal(second.changed, true);
  assert.ok(second.registryVersion > first.registryVersion);
  assert.equal(store.stats().channels, 3);
  const byName = new Map<string, string>();
  for (const candidate of store.candidatesForHash(normalizeChannelEntry({ name: '#shared', secretHex: secretA }, 'published').channelHash, 100)) {
    byName.set(Buffer.from(candidate.fingerprint).toString('hex'), candidate.name);
  }
  const sharedFp = Buffer.from(normalizeChannelEntry({ name: '#shared', secretHex: secretA }, 'published').fingerprint).toString('hex');
  assert.equal(byName.get(sharedFp), '#shared-operator', 'operator name takes precedence over published');

  const unchanged = store.importSource('operator:test', 'operator', [
    { name: '#shared-operator', secretHex: secretA },
    { name: '#operator-only', secretHex: secretC },
  ]);
  assert.equal(unchanged.changed, false);
  assert.equal(unchanged.registryVersion, second.registryVersion);

  const removedPublished = store.removeSource('published:test');
  assert.equal(removedPublished.removedChannels, 1);
  assert.equal(store.stats().channels, 2, 'shared channel stays while the operator source still lists it');
  const removedOperator = store.removeSource('operator:test');
  assert.equal(removedOperator.removedChannels, 2);
  assert.equal(store.stats().channels, 0);
});

test('verified matches persist across reopen, reject stale registry versions and join current names', (t) => {
  const dir = tempDir(t);
  const config = testConfig(dir);
  let store = new PublicChannelStore(config);
  const imported = store.importSource('published:test', 'published', [{ name: '#example', secretHex: secretA }]);
  const version = imported.registryVersion;
  const fp = normalizeChannelEntry({ name: '#example', secretHex: secretA }, 'published').fingerprint;
  const key = Buffer.from('packet-key-1');
  store.putVerifiedMatch(key, fp, 'digest', 'safe [link]', 1_000, version);
  assert.deepEqual(store.getVerifiedMatch(key, version), { name: '#example', digest: 'digest', sample: 'safe [link]' });
  store.close();

  store = new PublicChannelStore(config);
  t.after(() => store.close());
  assert.deepEqual(store.getVerifiedMatch(key, version), { name: '#example', digest: 'digest', sample: 'safe [link]' });

  // A list change bumps the registry version: previously verified results are
  // re-checked rather than allowing a newly added colliding key to be missed.
  store.importSource('operator:test', 'operator', [{ name: '#renamed', secretHex: secretA }]);
  assert.equal(store.getVerifiedMatch(key, store.registryVersion()), null);
  store.putVerifiedMatch(key, fp, 'digest2', 'sample2', 2_000, store.registryVersion());
  assert.equal(store.getVerifiedMatch(key, store.registryVersion())?.name, '#renamed');
});

test('negative caching is persistent, TTL-bounded and invalidated by registry changes', (t) => {
  const dir = tempDir(t);
  const store = new PublicChannelStore(testConfig(dir));
  t.after(() => store.close());
  const imported = store.importSource('published:test', 'published', [{ name: '#example', secretHex: secretA }]);
  const key = Buffer.from('missing-packet');
  store.putNegative(key, 'none', 10_000, 5_000, imported.registryVersion);
  assert.equal(store.getNegative(key, 10_001, imported.registryVersion), 'none');
  assert.equal(store.getNegative(key, 15_001, imported.registryVersion), null, 'expired');
  assert.equal(store.getNegative(key, 10_001, imported.registryVersion + 1), null, 'stale version');

  store.putNegative(key, 'excluded', 10_000, 5_000, imported.registryVersion);
  assert.equal(store.getNegative(key, 10_001, imported.registryVersion), 'excluded');
  store.putNegative(key, 'ambiguous', 10_000, 5_000, imported.registryVersion);
  assert.equal(store.getNegative(key, 10_001, imported.registryVersion), 'ambiguous');
  store.close();

  const reopened = new PublicChannelStore(testConfig(dir));
  t.after(() => reopened.close());
  assert.equal(reopened.getNegative(key, 10_001, imported.registryVersion), 'ambiguous');
});

test('pending verification queue is bounded, ordered and prune-safe', (t) => {
  const dir = tempDir(t);
  const config = testConfig(dir, { pendingMaxRows: 2, pendingMaxAgeMs: 1_000 });
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  assert.equal(store.enqueuePending(Buffer.from('k1'), 1, 'raw1', 100), true);
  assert.equal(store.enqueuePending(Buffer.from('k2'), 2, 'raw2', 200), true);
  assert.equal(store.enqueuePending(Buffer.from('k3'), 3, 'raw3', 300), false);
  assert.equal(store.enqueuePending(Buffer.from('k1'), 1, 'raw1', 400), false, 'duplicate ignored');
  assert.equal(store.pendingCount(), 2);
  assert.deepEqual(store.pendingBatch(10).map((row) => row.rawHex), ['raw1', 'raw2']);

  const pruned = store.prune(1_200, 10);
  assert.equal(pruned.expiredPending, 1, 'raw1 is older than pendingMaxAgeMs');
  assert.equal(store.pendingCount(), 1);
  store.incrementPendingAttempt(Buffer.from('k2'));
  assert.equal(store.pendingBatch(1)[0]!.attempts, 1);
  store.deletePending(Buffer.from('k2'));
  assert.equal(store.pendingCount(), 0);
});

test('configured list files import, skip unchanged signatures and pick up changes', (t) => {
  const dir = tempDir(t);
  const file = join(dir, 'operator.jsonl');
  writeFileSync(file, '{"name":"#one"}\n{"name":"#two"}\n');
  const config = testConfig(dir, { operatorLists: [file] });
  const store = new PublicChannelStore(config);
  t.after(() => store.close());

  const first = store.syncConfiguredLists({ now: 100 });
  assert.equal(first.length, 1);
  assert.equal(first[0]!.changed, true);
  assert.equal(first[0]!.entries, 2);
  assert.equal(store.stats().channels, 2);

  const second = store.syncConfiguredLists({ now: 200 });
  assert.equal(second[0]!.skipped, true);
  assert.equal(second[0]!.changed, false);

  appendFileSync(file, '{"name":"#three"}\n');
  const third = store.syncConfiguredLists({ now: 300 });
  assert.equal(third[0]!.skipped, false);
  assert.equal(third[0]!.changed, true);
  assert.equal(store.stats().channels, 3);
});

test('pruning enforces bounded cache sizes and clears expired negative rows', (t) => {
  const dir = tempDir(t);
  const config = testConfig(dir, { verifiedCacheMaxRows: 2, negativeCacheMaxRows: 2 });
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  const imported = store.importSource('published:test', 'published', [{ name: '#example', secretHex: secretA }]);
  const fp = normalizeChannelEntry({ name: '#example', secretHex: secretA }, 'published').fingerprint;
  const version = imported.registryVersion;
  for (let i = 0; i < 3; i++) {
    store.putVerifiedMatch(Buffer.from(`v${i}`), fp, `d${i}`, 'sample', 1_000 + i, version);
    store.putNegative(Buffer.from(`n${i}`), 'none', 1_000 + i, 10_000, version);
  }
  const pruned = store.prune(2_000, 100);
  assert.equal(pruned.excessVerified, 1);
  assert.equal(pruned.excessNegative, 1);
  assert.equal(pruned.expiredNegative, 0);
  assert.ok(store.stats().verifiedMatches <= 2);
  assert.ok(store.stats().negativeCache <= 2);
});

test('builtin refresh seeds the documented registry and legacy operator hashtags', (t) => {
  const dir = tempDir(t);
  const config = testConfig(dir, {
    includePublishedRegistry: true,
    legacyHashtags: '#legacy-one,#legacy-two',
  });
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  const results = store.refreshBuiltinSources(500);
  assert.equal(results.length, 2);
  assert.equal(results[0]!.kind, 'published');
  assert.equal(results[1]!.kind, 'operator');
  const stats = store.stats();
  assert.ok(stats.channels >= results[0]!.entries + 2);
  assert.equal(stats.sources, 2);
});
