import assert from 'node:assert/strict';
import test from 'node:test';
import { createCipheriv, createHash, createHmac } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_PUBLIC_CHANNEL_CONFIG, type PublicChannelConfig } from './publicChannelConfig.js';
import { PublicChannelStore } from './publicChannelStore.js';
import { createPublicChannelChecker } from './publicChannelCheck.js';
import { runPublicChannelWorkerSlice, syncPublicChannelLists } from './publicChannelWorker.js';
import { runPublicChannelWorker } from '../workers/public-channel.js';

function setup(t: { after: (fn: () => void) => void }, overrides: Partial<PublicChannelConfig> = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'spam-public-channel-worker-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const config: PublicChannelConfig = {
    ...DEFAULT_PUBLIC_CHANNEL_CONFIG,
    dbPath: join(dir, 'public-channels.sqlite'),
    includePublishedRegistry: false,
    legacyHashtags: '',
    publishedLists: [],
    operatorLists: [],
    syncCandidateLimit: 0,
    workerCpuSliceMs: 10_000,
    workerMaxRowsPerSlice: 100,
    ...overrides,
  };
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  return { dir, config, store };
}

function packet(secretHex: string, message: string): { raw: string; hash: string } {
  const key = Buffer.from(secretHex, 'hex');
  const hash = createHash('sha256').update(key).digest().subarray(0, 1).toString('hex').toUpperCase();
  const text = Buffer.from(`sender: ${message}`, 'utf8');
  const plain = Buffer.alloc(Math.max(96, Math.ceil((5 + text.length) / 16) * 16));
  plain.writeUInt32LE(Math.floor(Date.now() / 1000) - 60, 0);
  plain[4] = 0;
  text.copy(plain, 5);
  const cipher = createCipheriv('aes-128-ecb', key, null);
  cipher.setAutoPadding(false);
  const data = Buffer.concat([cipher.update(plain), cipher.final()]);
  const mac = createHmac('sha256', Buffer.concat([key, Buffer.alloc(16)])).update(data).digest().subarray(0, 2);
  return { raw: `1500${hash}${mac.toString('hex')}${data.toString('hex')}`, hash };
}

test('worker slice respects row budget, processes queue and removes delivered rows', (t) => {
  const { config, store } = setup(t, { workerMaxRowsPerSlice: 2 });
  const secrets = ['11', '22', '33'].map((hex) => hex.repeat(16));
  store.importSource('operator:test', 'operator', secrets.map((secretHex, index) => ({ name: `#ch${index}`, secretHex })));
  const checker = createPublicChannelChecker(store, config, { now: () => 5_000 });
  const packets = secrets.map((secret, index) => packet(secret, `message ${index}`));
  for (const item of packets) assert.equal(checker(item.raw, item.hash), undefined);
  assert.equal(store.pendingCount(), 3);

  const first = runPublicChannelWorkerSlice(store, config, { now: () => 5_001 });
  assert.equal(first.processed, 2);
  assert.equal(first.matches, 2);
  assert.equal(first.pendingRemaining, 1);
  const second = runPublicChannelWorkerSlice(store, config, { now: () => 5_002 });
  assert.equal(second.processed, 1);
  assert.equal(second.matches, 1);
  assert.equal(store.pendingCount(), 0);

  for (const [index, item] of packets.entries()) {
    assert.equal(checker(item.raw, item.hash)?.channel, `#ch${index}`);
  }
});

test('worker defers a lookup at the CPU slice deadline without losing the pending row', (t) => {
  const { config, store } = setup(t, { workerCpuSliceMs: 1 });
  const secret = '44'.repeat(16);
  store.importSource('operator:test', 'operator', [{ name: '#slow', secretHex: secret }]);
  const checker = createPublicChannelChecker(store, config, { now: () => 6_000 });
  const item = packet(secret, 'defer me');
  checker(item.raw, item.hash);
  assert.equal(store.pendingCount(), 1);
  const times = [0, 0, 1_000, 1_000, 1_000];
  let index = 0;
  const stats = runPublicChannelWorkerSlice(store, config, {
    now: () => 6_001,
    nowPerf: () => times[Math.min(index++, times.length - 1)]!,
  });
  assert.equal(stats.processed, 0);
  assert.equal(stats.deferred, 1);
  assert.equal(store.pendingCount(), 1);
  assert.equal(store.pendingBatch(1)[0]!.attempts, 1);
});

test('worker slice prunes expired cache rows within its budget', (t) => {
  const { config, store } = setup(t, {});
  const imported = store.importSource('operator:test', 'operator', [{ name: '#p', secretHex: '55'.repeat(16) }]);
  store.putNegative(Buffer.from('expired'), 'none', 100, 50, imported.registryVersion);
  assert.equal(store.stats().negativeCache, 1);
  const stats = runPublicChannelWorkerSlice(store, config, { now: () => 500 });
  assert.equal(stats.pruned.expiredNegative, 1);
  assert.equal(store.stats().negativeCache, 0);
});

test('list refresh imports configured files and reports errors without crashing', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'spam-public-channel-list-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, 'operator.jsonl');
  writeFileSync(file, '{"name":"#file-one"}\n');
  const missing = join(dir, 'missing.jsonl');
  const config: PublicChannelConfig = {
    ...DEFAULT_PUBLIC_CHANNEL_CONFIG,
    dbPath: join(dir, 'public-channels.sqlite'),
    includePublishedRegistry: false,
    legacyHashtags: '',
    publishedLists: [],
    operatorLists: [file, missing],
  };
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  const first = syncPublicChannelLists(store, config, 100);
  assert.equal(first.changed, 1);
  assert.equal(first.errors.length, 1);
  assert.match(first.errors[0]!, /missing\.jsonl/);
  assert.equal(store.stats().channels, 1);
  const second = syncPublicChannelLists(store, config, 200);
  assert.equal(second.changed, 0);
});

test('worker entrypoint stops cleanly when its abort signal is already aborted', async (t) => {
  const { config } = setup(t);
  const controller = new AbortController();
  controller.abort();
  const logs: string[] = [];
  await runPublicChannelWorker({
    config,
    signal: controller.signal,
    sleep: async () => {},
    log: (line) => logs.push(line),
  });
  assert.ok(logs.some((line) => line.includes('worker stopped')));
});
