import { defineCachePolicy } from '../cache/policy.js';

export const SPAM_CACHE_POLICIES = Object.freeze({
  publicPackets: defineCachePolicy({
    id: 'spam_public_packets',
    source: 'src/spam/publicChannelCheck.ts',
    disposition: 'bounded-cache',
    name: 'spam_public_packets',
    maxEntries: 2_048,
    maxWeight: 1024 * 1024,
    ttlMs: 60 * 60 * 1000,
    scope: 'whole packet and channel within one public registry snapshot',
    invalidation: 'new checker per registry snapshot, eviction or expiry',
    negativeCaching: 'misses and exclusions use the same TTL as matches',
    singleFlight: 'synchronous lookup',
  }),
});
