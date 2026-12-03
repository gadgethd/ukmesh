import { PATH_CACHE_POLICIES } from './cachePolicies.js';
/**
 * Short-lived in-process cache for path-beta resolve results.
 * Entries are kept until a new MQTT observation arrives for that packet hash,
 * at which point the hash is invalidated so the next request re-resolves with
 * fresh (potentially multi-observer) data.
 *
 * Entries also expire after RESOLVE_CACHE_TTL_MS to prevent unbounded growth
 * over multi-day uptime.
 */

import { BoundedTtlMap } from '../cache/boundedTtlMap.js';

const RESOLVE_CACHE_TTL_MS = PATH_CACHE_POLICIES.resolutionCache.ttlMs;
const cache = new BoundedTtlMap<string, {
  data: unknown;
  packetHash: string;
  token: symbol;
}>(PATH_CACHE_POLICIES.resolutionCache, { ttlMs: RESOLVE_CACHE_TTL_MS });
const packetTokens = new BoundedTtlMap<string, symbol>(PATH_CACHE_POLICIES.invalidationVersions, {
  weightOf: (hash) => Buffer.byteLength(hash),
});

/** Capture the packet state before starting a resolve. Eviction also invalidates the token. */
export function captureResolveToken(packetHash: string): symbol {
  const existing = packetTokens.get(packetHash);
  if (existing !== undefined) return existing;
  const token = Symbol();
  packetTokens.set(packetHash, token);
  return token;
}

function packetHashFromKey(key: string): string {
  return key.split('|')[1]?.trim() ?? '';
}

/** Last visibility generation observed by the API read path. Background
 *  warmers have no repository dependency of their own, so they build keys from
 *  this value; if no API read has happened yet their entries are simply never
 *  served, which is safe. */
let observedVisibilityGeneration = 1;

export function noteVisibilityGeneration(generation: number): void {
  if (Number.isSafeInteger(generation) && generation > 0) {
    observedVisibilityGeneration = generation;
  }
}

/** The one cache-key format for every reader and writer.
 *
 * Keys embed the public-visibility generation so a privacy rematerialization
 * cannot serve a result computed under the previous policy. */
export function resolveCacheKey(
  kind: 'single' | 'multi',
  packetHash: string,
  network: string,
  visibilityGeneration: number = observedVisibilityGeneration,
  observer?: string | null,
): string {
  const prefix = kind === 'single' ? 'r' : 'm';
  const scope = observer ? `${observer}|` : '';
  return `${prefix}|${packetHash}|${network}|${scope}v${visibilityGeneration}`;
}

export function getResolveCache(key: string): unknown | undefined {
  const entry = cache.get(key);
  if (!entry) return undefined;
  if (packetTokens.get(entry.packetHash) !== entry.token) {
    cache.delete(key);
    return undefined;
  }
  return entry.data;
}

export function setResolveCache(key: string, result: unknown, startedWith?: symbol): void {
  const packetHash = packetHashFromKey(key);
  if (!packetHash) return;
  const token = startedWith ?? captureResolveToken(packetHash);
  if (startedWith !== undefined && packetTokens.get(packetHash) !== token) return;
  cache.set(key, { data: result, packetHash, token });
}

/** Invalidate all cached results for a given packet hash (all networks/observers). */
export function invalidateResolveCache(packetHash: string): void {
  packetTokens.delete(packetHash);
}

/** The Redis subscription had a gap, so any result could have missed an invalidation. */
export function clearResolvedPaths(): void {
  cache.clear();
  packetTokens.clear();
}

export function resolveCacheMetrics() {
  return {
    results: cache.metrics(),
    invalidations: packetTokens.metrics(),
    sticky: stickyNodeCache.metrics(),
    held: heldPathCache.metrics(),
  };
}

export type HeldPathEntry = {
  path: string[];
  resolvedAt: number;
  physical: boolean;
};

const HELD_PATH_TTL_MS = 30 * 60 * 1000;
const heldPathCache = new BoundedTtlMap<string, HeldPathEntry>(PATH_CACHE_POLICIES.heldPathCache, { ttlMs: HELD_PATH_TTL_MS, weightOf: (key, value) => key.length * 2 + value.path.length * 128 });

export function getHeldPath(packetHash: string, network: string): HeldPathEntry | undefined {
  const entry = heldPathCache.get(`${packetHash}|${network}`);
  return entry ? { ...entry, path: [...entry.path] } : undefined;
}

export function setHeldPath(
  packetHash: string,
  network: string,
  value: HeldPathEntry,
): void {
  if (!packetHash || !network || value.path.length === 0 || value.path.some((nodeId) => !nodeId)) return;
  heldPathCache.set(`${packetHash}|${network}`, { ...value, path: [...value.path] });
}

/**
 * Sticky node anchors — persists across resolve cache invalidations so that
 * re-resolutions triggered by new observations reuse the same high-confidence
 * hop assignments instead of picking different nodes each time.
 *
 * Keyed by `${packetHash}|${network}`, value is a map of normalizedHash → nodeId
 * for every hop that was resolved with confidence >= the purple threshold.
 * New high-confidence assignments are merged in (never overwritten with lower ones).
 */
const STICKY_NODE_TTL_MS = 30 * 60 * 1000; // 30 minutes
type StickyEntry = { hashToNodeId: Map<string, string>; updatedAt: number };
const stickyNodeCache = new BoundedTtlMap<string, StickyEntry>(PATH_CACHE_POLICIES.stickyNodeCache, { ttlMs: STICKY_NODE_TTL_MS, weightOf: (key, value) => key.length * 2 + value.hashToNodeId.size * 256 });
const STICKY_NODES_PER_PACKET_MAX = 64;

export function getStickyNodeMap(
  packetHash: string,
  network: string,
): { hashToNodeId: Map<string, string>; ageFraction: number } | undefined {
  const key = `${packetHash}|${network}`;
  const entry = stickyNodeCache.get(key);
  if (!entry) return undefined;
  const ageMs = Date.now() - entry.updatedAt;
  // ageFraction: 0 = brand new, 1 = at TTL boundary
  const ageFraction = ageMs / STICKY_NODE_TTL_MS;
  return { hashToNodeId: entry.hashToNodeId, ageFraction };
}

/** Save a pre-filtered hash→nodeId map of confident hops for this packet. */
export function mergeStickyNodes(
  packetHash: string,
  network: string,
  updates: Record<string, string>,
): void {
  if (Object.keys(updates).length === 0) return;
  const key = `${packetHash}|${network}`;
  let entry = stickyNodeCache.get(key);
  if (!entry) {
    entry = { hashToNodeId: new Map(), updatedAt: Date.now() };
    stickyNodeCache.set(key, entry);
  }
  for (const [hash, nodeId] of Object.entries(updates)) {
    if (
      !entry.hashToNodeId.has(hash)
      && entry.hashToNodeId.size >= STICKY_NODES_PER_PACKET_MAX
    ) break;
    if (hash && nodeId) entry.hashToNodeId.set(hash, nodeId);
  }
  entry.updatedAt = Date.now();
  stickyNodeCache.set(key, entry);
}
