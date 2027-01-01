import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { createHash } from 'node:crypto';
import { PUBLIC_CHANNELS } from '../mqtt/channelRegistry.js';
import { loadPublicChannelConfig, type PublicChannelConfig } from './publicChannelConfig.js';
import { deriveHashtagSecret, fingerprintForSecret } from './publicChannelLists.js';
import { PublicChannelStore } from './publicChannelStore.js';
import {
  normalizeChannelHash,
  packetCacheKey,
  verifyPacketCandidates,
  sanitizeVerifiedSample,
  channelHashForSecret,
  type VerificationResult,
  type VerifyCandidate,
} from './publicChannelVerify.js';

export interface PublicMatch {
  channel: string;
  digest: string;
  sample: string;
}

export { sanitizeVerifiedSample };

// ---------------------------------------------------------------------------
// In-memory compatibility checker (PUBLIC_CHANNELS + operator hashtags).
//
// The production/analyzer path uses the disk-backed database checker below;
// this small pure helper remains for the offline tool and focused unit tests.
// ---------------------------------------------------------------------------

export function inMemoryPublicCandidates(hashtags: string): VerifyCandidate[] {
  const channels = new Map<string, string>();
  for (const channel of PUBLIC_CHANNELS) channels.set(channel.secret.toLowerCase(), channel.name);
  for (const value of hashtags.split(',').slice(0, 64)) {
    const name = value.trim();
    if (!/^#[\p{L}\p{N}_-]{1,48}$/u.test(name)) continue;
    const secret = deriveHashtagSecret(name);
    const secretHex = secret.toString('hex');
    if (!channels.has(secretHex)) channels.set(secretHex, name);
  }
  const candidates: VerifyCandidate[] = [];
  for (const [secretHex, name] of channels) {
    const secret = Buffer.from(secretHex, 'hex');
    candidates.push({ fingerprint: fingerprintForSecret(secret), secret, name });
  }
  return candidates;
}

export function publicChannelCheck(hashtags: string) {
  const candidates = inMemoryPublicCandidates(hashtags);
  const buckets = new Map<number, VerifyCandidate[]>();
  for (const candidate of candidates) {
    const hash = channelHashForSecret(candidate.secret);
    const bucket = buckets.get(hash) ?? [];
    bucket.push(candidate);
    buckets.set(hash, bucket);
  }
  return (raw: string, hash: string): PublicMatch | 'excluded' | undefined => {
    const hashByte = normalizeChannelHash(hash);
    if (hashByte === null || !/^[a-f0-9]{4,600}$/i.test(raw)) return undefined;
    const bucket = buckets.get(hashByte);
    if (!bucket || bucket.length === 0) return undefined;
    const result = verifyPacketCandidates(raw, hash, bucket);
    if (result.status === 'match') {
      return { channel: result.channel, digest: result.digest, sample: result.sample };
    }
    if (result.status === 'excluded') return 'excluded';
    return undefined;
  };
}

type Check = ReturnType<typeof publicChannelCheck>;

// A packet can reappear on many analysis passes. Scope results to one public
// registry snapshot and the whole packet, never just its one-byte channel ID.
export function cachePublicPacketChecks(check: Check, now = Date.now): Check {
  const cache = new BoundedTtlMap<string, PublicMatch | 'excluded' | null>({
    name: 'spam_public_packets',
    maxEntries: 2048,
    maxWeight: 1024 * 1024,
    weightOf: (key, result) => key.length + Buffer.byteLength(JSON.stringify(result)),
    ttlMs: 60 * 60 * 1000,
    now,
  });
  return (raw, hash) => {
    if (!/^[A-F0-9]{2}$/.test(hash) || !/^[a-f0-9]{4,600}$/i.test(raw)) return undefined;
    const key = createHash('sha256').update(hash).update(raw.toLowerCase()).digest('hex');
    const cached = cache.get(key);
    if (cached !== undefined) return cached === null ? undefined : cached === 'excluded' ? cached : { ...cached };
    const result = check(raw, hash);
    cache.set(key, typeof result === 'object' ? { ...result } : result ?? null);
    return result;
  };
}

// ---------------------------------------------------------------------------
// Disk-backed public-channel checker (separate SQLite database).
// ---------------------------------------------------------------------------

export type PublicChannelCheckResult = PublicMatch | 'excluded' | undefined;

export interface PublicChannelCheckerOptions {
  now?: () => number;
}

export function recordVerification(
  store: PublicChannelStore,
  config: PublicChannelConfig,
  packetKey: Buffer,
  result: VerificationResult,
  now: number,
  registryVersion: number,
): PublicChannelCheckResult {
  switch (result.status) {
    case 'match':
      store.putVerifiedMatch(packetKey, result.fingerprint, result.digest, result.sample, now, registryVersion);
      return { channel: result.channel, digest: result.digest, sample: result.sample };
    case 'excluded':
      store.putNegative(packetKey, 'excluded', now, config.negativeTtlMs, registryVersion);
      return 'excluded';
    case 'ambiguous':
      store.putNegative(packetKey, 'ambiguous', now, config.negativeTtlMs, registryVersion);
      return undefined;
    case 'none':
      store.putNegative(packetKey, 'none', now, config.negativeTtlMs, registryVersion);
      return undefined;
    case 'deferred':
      return undefined;
  }
}

let lastStoreError = '';
let lastStoreErrorLoggedAt = 0;
function logStoreErrorThrottled(): void {
  if (!lastStoreError) return;
  const now = Date.now();
  if (now - lastStoreErrorLoggedAt < 60_000) return;
  lastStoreErrorLoggedAt = now;
  console.warn(`[spam-public-channel] store unavailable; falling back to unknown channel: ${lastStoreError}`);
}

export function createPublicChannelChecker(
  store: PublicChannelStore,
  config: PublicChannelConfig = store.config,
  options: PublicChannelCheckerOptions = {},
): (raw: string, hash: string) => PublicChannelCheckResult {
  const now = options.now ?? (() => Date.now());
  const rawPattern = new RegExp(`^[a-f0-9]{4,${Math.max(8, Math.trunc(config.maxRawHexChars))}}$`, 'i');
  return (raw: string, hash: string): PublicChannelCheckResult => {
    if (!rawPattern.test(raw)) return undefined;
    const hashByte = normalizeChannelHash(hash);
    if (hashByte === null) return undefined;
    try {
      const nowMs = now();
      const registryVersion = store.registryVersion();
      const packetKey = packetCacheKey(hash, raw);

      const verified = store.getVerifiedMatch(packetKey, registryVersion);
      if (verified) return { channel: verified.name, digest: verified.digest, sample: verified.sample };

      const negative = store.getNegative(packetKey, nowMs, registryVersion);
      if (negative) return negative === 'excluded' ? 'excluded' : undefined;

      const candidateCount = store.countCandidates(hashByte);
      if (candidateCount > config.maxCandidatesPerLookup) {
        // Fail closed: never guess when a 1-byte bucket cannot be fully checked.
        store.putNegative(packetKey, 'ambiguous', nowMs, config.negativeTtlMs, registryVersion);
        return undefined;
      }
      if (candidateCount > config.syncCandidateLimit) {
        // Too many candidates for the request/analyzer path. Queue the packet
        // for the bounded background verifier instead of burning CPU inline.
        store.enqueuePending(packetKey, hashByte, raw, nowMs);
        return undefined;
      }
      if (candidateCount === 0) {
        store.putNegative(packetKey, 'none', nowMs, config.negativeTtlMs, registryVersion);
        return undefined;
      }

      const candidates = store.candidatesForHash(hashByte, candidateCount);
      if (candidates.length !== candidateCount || store.registryVersion() !== registryVersion) {
        // A list import landed between the count and the candidate read.
        store.enqueuePending(packetKey, hashByte, raw, nowMs);
        return undefined;
      }
      const result = verifyPacketCandidates(raw, hash, candidates);
      if (result.status === 'deferred') {
        store.enqueuePending(packetKey, hashByte, raw, nowMs);
        return undefined;
      }
      return recordVerification(store, config, packetKey, result, nowMs, registryVersion);
    } catch (error) {
      lastStoreError = error instanceof Error ? error.message : String(error);
      logStoreErrorThrottled();
      return undefined;
    }
  };
}

let defaultStore: PublicChannelStore | null = null;
let defaultChecker: ((raw: string, hash: string) => PublicChannelCheckResult) | null = null;
let defaultAttemptAt = 0;
let defaultAttempted = false;

function getDefaultChecker(): ((raw: string, hash: string) => PublicChannelCheckResult) | null {
  if (defaultChecker) return defaultChecker;
  const now = Date.now();
  if (defaultAttempted && now - defaultAttemptAt < 30_000) return null;
  defaultAttempted = true;
  defaultAttemptAt = now;
  try {
    const config = loadPublicChannelConfig();
    if (!config.enabled) return null;
    defaultStore = PublicChannelStore.open(config);
    defaultStore.refreshBuiltinSources(now);
    defaultChecker = createPublicChannelChecker(defaultStore, config);
    return defaultChecker;
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (message !== lastStoreError) {
      lastStoreError = message;
      console.warn(`[spam-public-channel] database unavailable; public channel names disabled: ${message}`);
    }
    try { defaultStore?.close(); } catch { /* ignore */ }
    defaultStore = null;
    return null;
  }
}

/**
 * Request/analyzer path entry point. Reads/writes the separate SQLite index,
 * verifies small buckets inline and queues large buckets for the background
 * worker. Failures degrade to "unknown channel" without affecting spam
 * detection, privacy or incident history.
 */
export function checkPublicChannel(raw: string, hash: string): PublicChannelCheckResult {
  const checker = getDefaultChecker();
  if (!checker) return undefined;
  return checker(raw, hash);
}

/** Test/CLI helper: release the lazily opened default store. */
export function closeDefaultPublicChannelStore(): void {
  try { defaultStore?.close(); } catch { /* ignore */ }
  defaultStore = null;
  defaultChecker = null;
  defaultAttempted = false;
  defaultAttemptAt = 0;
}
