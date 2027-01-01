import assert from 'node:assert/strict';
import test from 'node:test';
import { createCipheriv, createHash, createHmac } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_PUBLIC_CHANNEL_CONFIG, type PublicChannelConfig } from './publicChannelConfig.js';
import { PublicChannelStore } from './publicChannelStore.js';
import { normalizeChannelEntry } from './publicChannelLists.js';
import { createPublicChannelChecker } from './publicChannelCheck.js';
import {
  classifyVerifiedCandidates,
  sanitizeVerifiedSample,
  verifyPacketCandidates,
} from './publicChannelVerify.js';
import { runPublicChannelWorkerSlice } from './publicChannelWorker.js';
import { buildIncidents } from './analyzer.js';
import { DEFAULT_SPAM_MESSAGE_CONFIG } from './config.js';
import { normalizeMessage } from './normalize.js';

function tempConfig(t: { after: (fn: () => void) => void }, overrides: Partial<PublicChannelConfig> = {}): {
  config: PublicChannelConfig;
  store: PublicChannelStore;
} {
  const dir = mkdtempSync(join(tmpdir(), 'spam-public-channel-check-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const config: PublicChannelConfig = {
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
  const store = new PublicChannelStore(config);
  t.after(() => store.close());
  return { config, store };
}

function buildPacket(secretHex: string, message: string, sender = 'sender'): { raw: string; hash: string } {
  const key = Buffer.from(secretHex, 'hex');
  const hash = createHash('sha256').update(key).digest().subarray(0, 1).toString('hex').toUpperCase();
  const text = Buffer.from(sender ? `${sender}: ${message}` : message, 'utf8');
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

function secretForHash(targetByte: number, tag: string): string {
  for (let i = 0; i < 100_000; i++) {
    const secret = createHash('sha256').update(`${tag}:${i}`).digest().subarray(0, 16);
    if (createHash('sha256').update(secret).digest()[0] === targetByte) return secret.toString('hex');
  }
  throw new Error('could not find colliding secret');
}

test('collision safety: a wrong key sharing the 1-byte hash is never reported and the true key is selected', () => {
  const secretA = createHash('sha256').update('true-channel').digest().subarray(0, 16).toString('hex');
  const targetByte = createHash('sha256').update(Buffer.from(secretA, 'hex')).digest()[0]!;
  const secretB = secretForHash(targetByte, 'colliding-channel');
  const { raw, hash } = buildPacket(secretA, 'hello @someone a@example.com https://example.com 01234 567890');
  const candidateA = normalizeChannelEntry({ name: '#true', secretHex: secretA }, 'operator');
  const candidateB = normalizeChannelEntry({ name: '#wrong', secretHex: secretB }, 'operator');

  const match = verifyPacketCandidates(raw, hash, [
    { fingerprint: candidateB.fingerprint, secret: candidateB.secret, name: candidateB.name },
    { fingerprint: candidateA.fingerprint, secret: candidateA.secret, name: candidateA.name },
  ]);
  assert.equal(match.status, 'match');
  assert.equal(match.channel, '#true');
  assert.equal(match.sample, 'hello [mention] [email] [link] [number]');

  const wrongOnly = verifyPacketCandidates(raw, hash, [
    { fingerprint: candidateB.fingerprint, secret: candidateB.secret, name: candidateB.name },
  ]);
  assert.equal(wrongOnly.status, 'none');
});

test('two distinct verified candidates are ambiguous and never produce a channel name', () => {
  const fp1 = createHash('sha256').update('one').digest();
  const fp2 = createHash('sha256').update('two').digest();
  const result = classifyVerifiedCandidates([
    { fingerprint: fp1, name: '#one', message: 'first', sender: 'a' },
    { fingerprint: fp2, name: '#two', message: 'second', sender: 'b' },
  ]);
  assert.equal(result.status, 'ambiguous');
  assert.equal('channel' in result, false);
  const duplicate = classifyVerifiedCandidates([
    { fingerprint: fp1, name: '#one', message: 'first', sender: 'a' },
    { fingerprint: fp1, name: '#one', message: 'first', sender: 'a' },
  ]);
  assert.equal(duplicate.status, 'match');
  assert.equal(duplicate.channel, '#one');
  const excluded = classifyVerifiedCandidates([{ fingerprint: fp1, name: '#one', message: 'x', sender: 'bot🚫' }]);
  assert.equal(excluded.status, 'excluded');
});

test('sanitised repeated-sample helper removes identifying content before display', () => {
  assert.equal(
    sanitizeVerifiedSample('BUY @nick mail a@example.com or call 01234 567890 shit https://x.test/a'),
    'BUY [mention] mail [email] or call [number] [redacted] [link]',
  );
  assert.ok(sanitizeVerifiedSample('x '.repeat(300)).length <= 161);
});

test('database checker verifies, caches positives/negatives and excludes marker senders', (t) => {
  const { config, store } = tempConfig(t);
  const secret = 'a1'.repeat(16);
  store.importSource('operator:test', 'operator', [{ name: '#example', secretHex: secret }]);
  const checker = createPublicChannelChecker(store, config, { now: () => 1_000 });

  let candidateReads = 0;
  const originalRead = store.candidatesForHash.bind(store);
  store.candidatesForHash = ((hash, limit) => {
    candidateReads += 1;
    return originalRead(hash, limit);
  }) as typeof store.candidatesForHash;

  const { raw, hash } = buildPacket(secret, 'hello world');
  assert.deepEqual(checker(raw, hash), { channel: '#example', digest: expectDigest('hello world'), sample: 'hello world' });
  assert.deepEqual(checker(raw, hash), { channel: '#example', digest: expectDigest('hello world'), sample: 'hello world' });
  assert.equal(candidateReads, 1, 'second lookup is served from the persistent positive cache');
  assert.equal(store.stats().verifiedMatches, 1);
  assert.equal(store.stats().negativeCache, 0);

  const excluded = buildPacket(secret, 'hidden', 'spammer🚫');
  assert.equal(checker(excluded.raw, excluded.hash), 'excluded');
  assert.equal(checker(excluded.raw, excluded.hash), 'excluded');
  assert.equal(store.stats().verifiedMatches, 1);

  let counts = 0;
  const originalCount = store.countCandidates.bind(store);
  store.countCandidates = ((hashByte) => {
    counts += 1;
    return originalCount(hashByte);
  }) as typeof store.countCandidates;
  const bytes = Buffer.from(raw, 'hex');
  bytes[2] = 0xfe; // different self-consistent packet: channel byte 0xfe, same ciphertext
  const missing = bytes.toString('hex');
  assert.equal(checker(missing, 'FE'), undefined);
  assert.equal(checker(missing, 'FE'), undefined);
  assert.equal(counts, 1, 'second miss is served from the negative cache');
});

function expectDigest(message: string): string {
  return createHash('sha256').update(message).digest('hex');
}

test('large 1-byte buckets are queued for the bounded worker, then resolved from cache', (t) => {
  const { config, store } = tempConfig(t, { syncCandidateLimit: 1 });
  const secret = createHash('sha256').update('true-queued').digest().subarray(0, 16).toString('hex');
  const targetByte = createHash('sha256').update(Buffer.from(secret, 'hex')).digest()[0]!;
  const other = secretForHash(targetByte, 'other-queued');
  store.importSource('operator:test', 'operator', [
    { name: '#true', secretHex: secret },
    { name: '#other', secretHex: other },
  ]);
  const checker = createPublicChannelChecker(store, config, { now: () => 2_000 });
  const { raw, hash } = buildPacket(secret, 'queued message');
  assert.equal(checker(raw, hash), undefined);
  assert.equal(store.pendingCount(), 1);

  const stats = runPublicChannelWorkerSlice(store, config, { now: () => 2_001 });
  assert.equal(stats.processed, 1);
  assert.equal(stats.matches, 1);
  assert.equal(store.pendingCount(), 0);
  assert.deepEqual(checker(raw, hash), { channel: '#true', digest: expectDigest('queued message'), sample: 'queued message' });
});

test('checker fails closed when a bucket exceeds the hard candidate cap', (t) => {
  const { config, store } = tempConfig(t, { syncCandidateLimit: 100, maxCandidatesPerLookup: 1 });
  const secret = createHash('sha256').update('true-capped').digest().subarray(0, 16).toString('hex');
  const targetByte = createHash('sha256').update(Buffer.from(secret, 'hex')).digest()[0]!;
  const other = secretForHash(targetByte, 'other-capped');
  store.importSource('operator:test', 'operator', [
    { name: '#true', secretHex: secret },
    { name: '#other', secretHex: other },
  ]);
  const checker = createPublicChannelChecker(store, config, { now: () => 3_000 });
  const { raw, hash } = buildPacket(secret, 'must not be attributed');
  assert.equal(checker(raw, hash), undefined);
  assert.equal(store.pendingCount(), 0);
  assert.equal(store.getNegative(Buffer.from(packetKeyFor(hash, raw)), 3_000, store.registryVersion()), 'ambiguous');
});

function packetKeyFor(hash: string, raw: string): Buffer {
  return createHash('sha256').update('spam-public-channel-v1\0').update(hash.toUpperCase()).update('\0')
    .update(raw.toLowerCase()).digest();
}

test('registry version changes invalidate negative cache and pick up new public entries', (t) => {
  const { config, store } = tempConfig(t);
  const secret = createHash('sha256').update('late-entry').digest().subarray(0, 16).toString('hex');
  const { raw, hash } = buildPacket(secret, 'late match');
  const checker = createPublicChannelChecker(store, config, { now: () => 4_000 });
  assert.equal(checker(raw, hash), undefined);
  assert.equal(store.stats().negativeCache, 1);
  store.importSource('operator:test', 'operator', [{ name: '#late', secretHex: secret }]);
  assert.deepEqual(checker(raw, hash), { channel: '#late', digest: expectDigest('late match'), sample: 'late match' });
});

test('verification defers when its cooperative deadline expires', () => {
  const secret = 'ab'.repeat(16);
  const { raw, hash } = buildPacket(secret, 'hello');
  const candidate = normalizeChannelEntry({ name: '#example', secretHex: secret }, 'operator');
  const result = verifyPacketCandidates(raw, hash, [
    { fingerprint: candidate.fingerprint, secret: candidate.secret, name: candidate.name },
  ], { deadlinePerf: 500, nowPerf: () => 1_000 });
  assert.equal(result.status, 'deferred');
});

test('verified public-channel matches feed encrypted incidents with sanitised repeated samples', (t) => {
  const { config, store } = tempConfig(t);
  const secret = 'c3'.repeat(16);
  store.importSource('operator:test', 'operator', [{ name: '#verified', secretHex: secret }]);
  const checker = createPublicChannelChecker(store, config, { now: () => 5_000 });
  const message = 'Join https://evil.example/x now @friend 01234 567890';
  const { raw, hash } = buildPacket(secret, message, 'PromoBot');
  const match = checker(raw, hash);
  assert.ok(match && match !== 'excluded');
  assert.equal(match.channel, '#verified');

  const records = Array.from({ length: 8 }, (_, index) => ({
    id: `p${index}`, network: 'ukmesh', sender: '', text: '', norm: normalizeMessage(''),
    channelHash: hash, channelLabel: 'Unknown channel (encrypted)', encryptedPattern: 'opaque-pattern',
    publicMatch: { ...match },
    observedAt: index * 30_000,
    observers: [
      { observerId: String(index % 2), lat: 51, lon: -1 },
      { observerId: 'other', lat: 51, lon: -1 },
    ],
  }));
  const [item] = buildIncidents(records, 5_000, DEFAULT_SPAM_MESSAGE_CONFIG);
  assert.ok(item);
  assert.deepEqual(item.publicJson.channels, ['#verified']);
  assert.match(item.publicJson.sampleMessage, /\[link\]/);
  assert.ok(!item.publicJson.sampleMessage.includes('evil.example'));
  assert.ok(!item.publicJson.sampleMessage.includes('01234'));
  assert.equal(item.publicJson.sampleMessage, sanitizeVerifiedSample(message));
});
