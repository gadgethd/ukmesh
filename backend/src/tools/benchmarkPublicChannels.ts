import 'node:process';
import { createCipheriv, createHash, createHmac } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { DEFAULT_PUBLIC_CHANNEL_CONFIG, type PublicChannelConfig } from '../spam/publicChannelConfig.js';
import { PublicChannelStore } from '../spam/publicChannelStore.js';
import { normalizeChannelEntry, deriveHashtagSecret } from '../spam/publicChannelLists.js';
import { createPublicChannelChecker } from '../spam/publicChannelCheck.js';
import { packetCacheKey, verifyPacketCandidates } from '../spam/publicChannelVerify.js';

// ---------------------------------------------------------------------------
// Performance benchmark for the separate Spam Watch public-channel database.
//
// Default run uses 200,000 synthetic documented hashtag entries; use
// --entries=1000000 (or more) to exercise the million-entry target. The
// synthetic list contains only generated hashtags, never real secrets.
// ---------------------------------------------------------------------------

interface Args {
  entries: number;
  db?: string;
  keepDb: boolean;
  verifySamples: number;
  indexSamples: number;
  cacheSamples: number;
  json: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    entries: 200_000, keepDb: false, verifySamples: 20, indexSamples: 20, cacheSamples: 1_000, json: false,
  };
  for (const raw of argv) {
    const [key, value] = raw.split('=', 2);
    if (key === '--entries') args.entries = Math.max(1, Number(value));
    else if (key === '--db') { args.db = value; args.keepDb = true; }
    else if (key === '--keep-db') args.keepDb = true;
    else if (key === '--verify-samples') args.verifySamples = Math.max(1, Number(value));
    else if (key === '--index-samples') args.indexSamples = Math.max(1, Number(value));
    else if (key === '--cache-samples') args.cacheSamples = Math.max(1, Number(value));
    else if (key === '--json') args.json = true;
    else if (key === '--help' || key === '-h') {
      console.log('Usage: node dist/tools/benchmarkPublicChannels.js [--entries=N] [--db=path] [--keep-db] [--json]');
      process.exit(0);
    } else throw new Error(`unknown option: ${raw}`);
  }
  if (!Number.isSafeInteger(args.entries) || args.entries < 1) throw new Error('--entries must be positive');
  return args;
}

function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[index]!;
}

function round(value: number): number {
  return Math.round(value * 1000) / 1000;
}

function packet(secretHex: string, message: string): { raw: string; hash: string } {
  const key = Buffer.from(secretHex, 'hex');
  const hash = createHash('sha256').update(key).digest().subarray(0, 1).toString('hex').toUpperCase();
  const text = Buffer.from(`bench: ${message}`, 'utf8');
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

function* syntheticEntries(count: number): Generator<{ name: string }> {
  yield { name: '#bench-target' };
  for (let i = 1; i < count; i++) yield { name: `#bench-${i}` };
}

export function runBenchmark(args: Args): Record<string, unknown> {
  const dir = args.db ? undefined : mkdtempSync(join(tmpdir(), 'spam-public-channel-bench-'));
  const dbPath = args.db ?? join(dir!, 'public-channels.sqlite');
  const config: PublicChannelConfig = {
    ...DEFAULT_PUBLIC_CHANNEL_CONFIG,
    dbPath,
    includePublishedRegistry: false,
    legacyHashtags: '',
    publishedLists: [],
    operatorLists: [],
  };
  try {
    const store = new PublicChannelStore(config);
    try {
      const importStarted = performance.now();
      const imported = store.importSource('benchmark:synthetic', 'operator', syntheticEntries(args.entries), {
        now: 1_000,
      });
      const importMs = performance.now() - importStarted;

      const targetSecret = deriveHashtagSecret('#bench-target').toString('hex');
      const target = normalizeChannelEntry({ name: '#bench-target', secretHex: targetSecret }, 'operator');
      const targetPacket = packet(targetSecret, 'benchmark message for the public channel');
      const bucketCount = store.countCandidates(target.channelHash);
      const version = store.registryVersion();

      const countSamples: number[] = [];
      for (let i = 0; i < args.cacheSamples; i++) {
        const started = performance.now();
        store.countCandidates((target.channelHash + i) & 0xff);
        countSamples.push(performance.now() - started);
      }

      const indexSamples: number[] = [];
      const lookupSamples: number[] = [];
      let verifiedResult: ReturnType<typeof verifyPacketCandidates> | undefined;
      for (let i = 0; i < Math.max(args.indexSamples, args.verifySamples); i++) {
        const started = performance.now();
        const candidates = store.candidatesForHash(target.channelHash, bucketCount);
        const fetched = performance.now() - started;
        if (i < args.indexSamples) indexSamples.push(fetched);
        if (i < args.verifySamples) {
          const startedVerify = performance.now();
          verifiedResult = verifyPacketCandidates(targetPacket.raw, targetPacket.hash, candidates);
          lookupSamples.push(performance.now() - startedVerify);
        }
      }
      if (verifiedResult?.status !== 'match' || verifiedResult.channel !== '#bench-target') {
        throw new Error('benchmark verification did not produce the expected public match');
      }

      const checker = createPublicChannelChecker(store, config, { now: () => 5_000 });
      const positiveKey = packetCacheKey(targetPacket.hash, targetPacket.raw);
      store.putVerifiedMatch(
        positiveKey, verifiedResult.fingerprint, verifiedResult.digest, verifiedResult.sample, 5_000, version,
      );
      const positiveSamples: number[] = [];
      for (let i = 0; i < args.cacheSamples; i++) {
        const started = performance.now();
        const result = checker(targetPacket.raw, targetPacket.hash);
        if (result === undefined || result === 'excluded' || result.channel !== '#bench-target') {
          throw new Error('positive cache lookup failed');
        }
        positiveSamples.push(performance.now() - started);
      }

      const unknownSecret = createHash('sha256').update('benchmark-unknown-secret').digest().subarray(0, 16).toString('hex');
      const unknownPacket = packet(unknownSecret, 'never imported');
      const unknownKey = packetCacheKey(unknownPacket.hash, unknownPacket.raw);
      store.putNegative(unknownKey, 'none', 5_000, config.negativeTtlMs, version);
      const negativeSamples: number[] = [];
      for (let i = 0; i < args.cacheSamples; i++) {
        const started = performance.now();
        const result = checker(unknownPacket.raw, unknownPacket.hash);
        if (result !== undefined) throw new Error('negative cache lookup returned a result');
        negativeSamples.push(performance.now() - started);
      }

      const memory = process.memoryUsage();
      const storeStats = store.stats();
      const dbBytes = storeStats.dbBytes;
      return {
        node: process.version,
        entriesRequested: args.entries,
        entriesImported: imported.entries,
        importMs: round(importMs),
        importRowsPerSecond: Math.round(imported.entries / (importMs / 1000)),
        channels: storeStats.channels,
        dbBytes,
        targetChannelHash: target.channelHash.toString(16).padStart(2, '0'),
        candidatesInBucket: bucketCount,
        countQueryMs: {
          p50: round(percentile(countSamples, 50)), p95: round(percentile(countSamples, 95)),
        },
        candidateQueryMs: {
          p50: round(percentile(indexSamples, 50)), p95: round(percentile(indexSamples, 95)),
        },
        uncachedVerificationMs: {
          p50: round(percentile(lookupSamples, 50)), p95: round(percentile(lookupSamples, 95)),
          samples: lookupSamples.length,
        },
        positiveCacheMs: {
          p50: round(percentile(positiveSamples, 50)), p95: round(percentile(positiveSamples, 95)),
          samples: positiveSamples.length,
        },
        negativeCacheMs: {
          p50: round(percentile(negativeSamples, 50)), p95: round(percentile(negativeSamples, 95)),
          samples: negativeSamples.length,
        },
        memory: {
          heapUsedMB: round(memory.heapUsed / 1_048_576),
          rssMB: round(memory.rss / 1_048_576),
          externalMB: round(memory.external / 1_048_576),
        },
      };
    } finally {
      store.close();
    }
  } finally {
    if (!args.keepDb && dir) rmSync(dir, { recursive: true, force: true });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const args = parseArgs(process.argv.slice(2));
    const result = runBenchmark(args);
    if (args.json) console.log(JSON.stringify(result, null, 2));
    else {
      const r = result as Record<string, unknown>;
      console.log(`public-channel benchmark: entries=${r['entriesImported']} import=${r['importMs']}ms ` +
        `(${r['importRowsPerSecond']} rows/s) db=${r['dbBytes']}B bucket=${r['candidatesInBucket']}`);
      console.log(JSON.stringify(result, null, 2));
    }
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    process.exitCode = 1;
  }
}
