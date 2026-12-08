import type { createPublicPolicyReader } from '../privacy/policyReader.js';
import { WS_CACHE_POLICIES } from './cachePolicies.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { getNodes } from '../repositories/nodeReads.js';
import { getRecentPackets, getRecentMessages } from '../repositories/packetReads.js';
import { getViableLinks } from '../repositories/topologyReads.js';
import { analyticsQuery } from '../db/runtime.js';
import { publicInitialViableLinks, selectInitialViableLinks } from './initialStateLinks.js';
import { loadInitialMapNodes } from './initialStateNodes.js';
import { readRecentWithPending } from '../ram/liveRead.js';
import { measureSnapshotWeight } from './cacheWeight.js';
import type { PrivatePrefixCache } from '../privacy/privatePrefixCache.js';
import { WS_INITIAL_STATE_DB_TIMEOUT_MS, WS_INITIAL_STATE_MAX_VIABLE_LINKS } from './socketSettings.js';

type PublicPolicyReader = ReturnType<typeof createPublicPolicyReader>;

type InitialStateRow = Record<string, unknown>;

function newestTimestamp(...values: unknown[]): unknown {
  let newest: unknown;
  let newestMs = Number.NEGATIVE_INFINITY;
  for (const value of values) {
    if (value == null) continue;
    const parsed = Date.parse(String(value));
    if (Number.isFinite(parsed) && parsed > newestMs) {
      newest = value;
      newestMs = parsed;
    }
  }
  return newest;
}

function slimInitialNode(raw: InitialStateRow): InitialStateRow {
  const lastSeen = newestTimestamp(
    raw['last_seen'],
    raw['last_rx_at'],
    raw['last_status_at'],
    raw['last_path_evidence_at'],
  );
  return {
    node_id: raw['node_id'],
    name: raw['name'],
    lat: raw['lat'],
    lon: raw['lon'],
    iata: raw['observer_iata'] ?? raw['iata'],
    observer_iata: raw['observer_iata'],
    role: raw['role'],
    last_seen: lastSeen,
    last_rx_at: raw['last_rx_at'],
    last_status_at: raw['last_status_at'],
    is_online: raw['is_online'],
    hardware_model: raw['hardware_model'],
    advert_count: raw['advert_count'],
    elevation_m: raw['elevation_m'],
    // Required for the per-repeater RF footprint action in the map popup.
    public_key: raw['public_key'],
  };
}

function slimInitialPacket(raw: InitialStateRow): InitialStateRow {
  return {
    time: raw['time'],
    packet_hash: raw['packet_hash'],
    rx_node_id: raw['rx_node_id'],
    src_node_id: raw['src_node_id'],
    observer_node_ids: raw['observer_node_ids'],
    iata: raw['iata'],
    observer_iatas: raw['observer_iatas'],
    topic: raw['topic'],
    packet_type: raw['packet_type'],
    hop_count: raw['hop_count'],
    rssi: raw['rssi'],
    snr: raw['snr'],
    summary: raw['summary'],
    advert_count: raw['advert_count'],
    path_hashes: raw['path_hashes'],
    path_hash_size_bytes: raw['path_hash_size_bytes'],
    rx_count: raw['rx_count'],
    tx_count: raw['tx_count'],
    tags: raw['tags'],
    tag_confidence: raw['tag_confidence'],
  };
}

// Viable links change slowly (based on historical packet accumulation).
// Keep the scoped link snapshot off the connect path for five minutes per
// network/observer combination.
const VIABLE_LINK_CACHE_TTL_MS = WS_CACHE_POLICIES.viableLinksCache.ttlMs;
const snapshotWeights = new WeakMap<object, number>();
const preparedSnapshotWeight = (_key: string, value: object): number =>
  snapshotWeights.get(value) ?? Number.POSITIVE_INFINITY;
const viableLinksCache = new BoundedTtlMap<string, {
  ts: number;
  data: Awaited<ReturnType<typeof getViableLinks>>;
}>(WS_CACHE_POLICIES.viableLinksCache, { weightOf: preparedSnapshotWeight });

/**
 * Connecting clients share one snapshot per network/observer/region and privacy
 * generation. The cache policy owns its age; singleflight shares cold reads.
 */
const INITIAL_STATE_TTL_MS = WS_CACHE_POLICIES.initialStateCache.ttlMs; // 60 s — live WS updates keep clients current
type InitialStateEntry = {
  ts: number;
  generation: number;
  nodes: InitialStateRow[];
  packets: InitialStateRow[];
  messages: InitialStateRow[];
  viableLinks: Awaited<ReturnType<typeof getViableLinks>>;
};
const initialStateCache = new BoundedTtlMap<string, InitialStateEntry>(
  WS_CACHE_POLICIES.initialStateCache, { weightOf: preparedSnapshotWeight },
);
const initialStateInflight = new Map<string, Promise<InitialStateEntry>>();
export async function fetchInitialState(
  loadCurrentPublicPrivacyPolicy: PublicPolicyReader,
  network: string | undefined, observer: string | undefined, region?: string,
  preflightSignal?: AbortSignal): Promise<InitialStateEntry> {
  const policy = await loadCurrentPublicPrivacyPolicy(preflightSignal);
  if (!policy) throw new Error('WS_PUBLIC_AUTHORITY_UNAVAILABLE');
  const key = `${network ?? ''}:${observer ?? ''}${region ? `:region-${region}` : ''}`;
  const cached = initialStateCache.get(key);
  if (cached && cached.generation === policy.currentGeneration && (Date.now() - cached.ts) < INITIAL_STATE_TTL_MS) return cached;

  // If a fetch is already in flight for this key, share it — don't pile on the DB.
  const existing = initialStateInflight.get(key);
  if (existing) return existing;
  if (initialStateInflight.size >= 128) {
    throw new Error('WS_INITIAL_STATE_OVERLOADED');
  }

  const promise = (async () => {
    const attempt = new AbortController();
    try {
      // Keep the configured read deadline so cold work cannot retain an
      // initial-state gate slot and a pool connection for minutes.
      const signal = AbortSignal.any([attempt.signal, AbortSignal.timeout(WS_INITIAL_STATE_DB_TIMEOUT_MS)]);
      // getRecentPackets: 5-minute window, all types (fast, CTE aggregation ~16 ms).
      // getRecentMessages: last 200 GRP (type=5) from Postgres so the feed can
      //   seed a proper message cache on first load instead of relying on live traffic.
      const [packets, messages, rawViableLinks] = await Promise.all([
        readRecentWithPending(
          (hashes) => getRecentPackets(7, network, observer, 'full', signal, undefined, hashes, region),
          { limit: 7, network, observer, region },
        ),
        readRecentWithPending(
          (hashes) => getRecentMessages(200, network, observer, signal, analyticsQuery, hashes, region),
          // Message history is group-text only: keep the pending merge in the
          // same contract as getRecentMessages (packet_type = 5).
          { limit: 200, network, observer, region, includePayload: true, packetTypes: [5], rowKind: 'messages' },
        ),
        getCachedViableLinks(network, observer, signal, policy, region),
      ]);
      const slimPackets = packets.map((packet) => slimInitialPacket(packet as InitialStateRow));
      const slimMessages = messages.map((message) => slimInitialPacket(message as InitialStateRow));
      const rawNodes = await loadInitialMapNodes(
        getNodes, network, observer, [...packets, ...messages], region, signal,
      );
      const nodes = rawNodes.map((node) => slimInitialNode(node as InitialStateRow));
      let viableLinks = rawViableLinks;
      if (region) {
        const regionNodeIds = new Set(nodes.map((node) => String(node['node_id']).toUpperCase()));
        viableLinks = selectInitialViableLinks(rawViableLinks.filter(link =>
          regionNodeIds.has(link.node_a_id.toUpperCase()) && regionNodeIds.has(link.node_b_id.toUpperCase())
        ), WS_INITIAL_STATE_MAX_VIABLE_LINKS);
      }
      const entry: InitialStateEntry = {
        ts: Date.now(),
        generation: policy.currentGeneration,
        nodes,
        packets: slimPackets,
        messages: slimMessages,
        viableLinks,
      };
      snapshotWeights.set(entry, await measureSnapshotWeight(entry, signal));
      const current = await loadCurrentPublicPrivacyPolicy(signal);
      signal.throwIfAborted();
      if (!current || current.currentGeneration !== entry.generation) throw new Error('WS_INITIAL_STATE_POLICY_CHANGED');
      initialStateCache.set(key, entry);
      return entry;
    } finally {
      // A failed parallel read must release its siblings before the next attempt.
      attempt.abort();
      initialStateInflight.delete(key);
    }
  })();

  initialStateInflight.set(key, promise);
  return promise;
}

function cacheKey(network?: string, observer?: string): string {
  return `${network ?? 'all'}|${observer ?? 'all'}`;
}

async function getCachedViableLinks(
  network: string | undefined,
  observer: string | undefined,
  signal: AbortSignal,
  policy: PrivatePrefixCache,
  region?: string,
) {
  const key = `${cacheKey(network, observer)}:${policy.currentGeneration}${region ? `:region-${region}` : ''}`;
  const cached = viableLinksCache.get(key);
  if (cached && (Date.now() - cached.ts) < VIABLE_LINK_CACHE_TTL_MS) return cached.data;
  const candidates = await getViableLinks(network, observer, signal, region);
  const publicLinks = await publicInitialViableLinks(candidates, policy, signal);
  // Region map membership is applied to the current node snapshot before ranking.
  // Other scopes only ever consume the ranked seed. Weigh and retain that smaller array.
  const data = region ? publicLinks : selectInitialViableLinks(publicLinks, WS_INITIAL_STATE_MAX_VIABLE_LINKS);
  const entry = { ts: Date.now(), data };
  snapshotWeights.set(entry, await measureSnapshotWeight(entry, signal));
  signal.throwIfAborted();
  viableLinksCache.set(key, entry);
  return data;
}
