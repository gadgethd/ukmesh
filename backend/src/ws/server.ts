import { WS_CACHE_POLICIES } from './cachePolicies.js';
import { boundedEnvInteger } from '../platform/config/boundedNumber.js';
import { WebSocketServer, WebSocket } from 'ws';
import type { IncomingMessage } from 'node:http';
import type { Server } from 'node:http';
import type { WSMessage, LivePacket } from '../types/index.js';
import { getNodePrivacyRows, getNodes } from '../repositories/nodeReads.js';
import { getRecentPackets, getRecentMessages } from '../repositories/packetReads.js';
import { getViableLinks } from '../repositories/topologyReads.js';
import {
  InvalidPublicNetworkScopeError,
  PublicAllScopeForbiddenError,
  resolvePublicNetworkScope,
} from '../http/requestScope.js';
import { networkMatchesScope } from '../networks.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import {
  BoundedAsyncGate,
  BoundedTaskQueueFullError,
  websocketAdmissionDecision,
} from './limits.js';
import { authorizePublicWsMessage } from './privacy.js';
import { createPacketJournal, packetCursorBounds, validPacketCursor } from './packetJournal.js';
import { subscribeLive } from './liveBus.js';
import { createPublicPolicyReader } from '../privacy/policyReader.js';
import { analyticsQuery, query } from '../db/runtime.js';
import { createPublicBatch } from '../privacy/publicBatch.js';
import { trustedClientIp } from '../http/trustedProxy.js';
import { websocketAdmissionsTotal, websocketClients, publicLiveOutcomesTotal } from '../metrics/websocket.js';
import { selectInitialViableLinks } from './initialStateLinks.js';
import { loadInitialMapNodes } from './initialStateNodes.js';
import { readRecentWithPending } from '../ram/liveRead.js';
import { parseRegionFilter } from '../regions/filter.js';
import { ApiInputError } from '../platform/apiInputError.js';
import { measureSnapshotWeight } from './cacheWeight.js';
import { INITIAL_STATE_COLUMNS_FORMAT, INITIAL_STATE_FORMAT_PARAMETER, encodeInitialStateColumns } from '../contracts/initialStateColumns.generated.js';

const loadCurrentPublicPrivacyPolicy = createPublicPolicyReader(query);

const LOG_WS_PACKETS = process.env['LOG_WS_PACKETS'] === '1';
const WS_INITIAL_STATE_ENABLED = process.env['WS_INITIAL_STATE_ENABLED'] === '1';

const WS_MAX_PAYLOAD_BYTES = boundedEnvInteger('WS_MAX_PAYLOAD_BYTES', 64 * 1024, 1_024, 1_048_576);
const WS_MAX_QUEUE_BYTES = boundedEnvInteger('WS_MAX_QUEUE_BYTES', 8 * 1_048_576, 16 * 1024, 32 * 1_048_576);
const WS_MAX_BUFFERED_BYTES = boundedEnvInteger('WS_MAX_BUFFERED_BYTES', 32 * 1_048_576, WS_MAX_QUEUE_BYTES, 128 * 1_048_576);
const WS_MAX_CONNECTIONS = boundedEnvInteger('WS_MAX_CONNECTIONS', 500, 1, 10_000);
const WS_MAX_CONNECTIONS_PER_IP = boundedEnvInteger('WS_MAX_CONNECTIONS_PER_IP', 20, 1, 1_000);
const WS_HANDSHAKES_PER_IP_PER_MINUTE = boundedEnvInteger('WS_HANDSHAKES_PER_IP_PER_MINUTE', 30, 1, 10_000);
const WS_MAX_PENDING_HANDSHAKES = boundedEnvInteger('WS_MAX_PENDING_HANDSHAKES', 32, 1, 1_000);
const WS_INITIAL_STATE_CONCURRENCY = boundedEnvInteger('WS_INITIAL_STATE_CONCURRENCY', 8, 1, 128);
const WS_INITIAL_STATE_QUEUE_MAX = boundedEnvInteger('WS_INITIAL_STATE_QUEUE_MAX', 64, 0, 1_000);
const WS_INITIAL_STATE_MAX_BYTES = boundedEnvInteger('WS_INITIAL_STATE_MAX_BYTES', 4 * 1_048_576, 16 * 1024, 32 * 1_048_576);
const WS_INITIAL_STATE_MAX_VIABLE_LINKS = boundedEnvInteger('WS_INITIAL_STATE_MAX_VIABLE_LINKS', 20_000, 1, 100_000);
const WS_INITIAL_STATE_DB_TIMEOUT_MS = boundedEnvInteger('WS_INITIAL_STATE_DB_TIMEOUT_MS', 8_000, 1_000, 60_000);
const WS_HEARTBEAT_INTERVAL_MS = boundedEnvInteger('WS_HEARTBEAT_INTERVAL_MS', 30_000, 5_000, 120_000);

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

function estimatedJsonBytes(value: unknown, stopAfter: number): number {
  let bytes = 0;
  const stack: unknown[] = [value];
  while (stack.length > 0 && bytes <= stopAfter) {
    const current = stack.pop();
    if (current == null) {
      bytes += 4;
    } else if (typeof current === 'string') {
      bytes += Buffer.byteLength(current, 'utf8') + 2;
    } else if (typeof current === 'number') {
      bytes += String(current).length + 4;
    } else if (typeof current === 'boolean') {
      bytes += current ? 4 : 5;
    } else if (Array.isArray(current)) {
      bytes += current.length + 2;
      stack.push(...current);
    } else if (typeof current === 'object') {
      const entries = Object.entries(current);
      bytes += entries.length + 2;
      for (const [key, entry] of entries) {
        bytes += Buffer.byteLength(key) + 3;
        stack.push(entry);
      }
    }
  }
  return bytes;
}

function initialStateEstimateExceedsLimit(entry: InitialStateEntry): boolean {
  return estimatedJsonBytes({
    type: 'initial_state',
    data: {
      nodes: entry.nodes,
      packets: entry.packets,
      messages: entry.messages,
      viable_links: entry.viableLinks,
    },
    ts: Date.now(),
  }, WS_INITIAL_STATE_MAX_BYTES) > WS_INITIAL_STATE_MAX_BYTES;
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
async function fetchInitialState(network: string | undefined, observer: string | undefined, region?: string): Promise<InitialStateEntry> {
  const policy = await loadCurrentPublicPrivacyPolicy();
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
    try {
      // Keep the configured read deadline so cold work cannot retain an
      // initial-state gate slot and a pool connection for minutes.
      const signal = AbortSignal.timeout(WS_INITIAL_STATE_DB_TIMEOUT_MS);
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
        getCachedViableLinks(network, observer, signal, policy.currentGeneration, region),
      ]);
      const slimPackets = packets.map((packet) => slimInitialPacket(packet as InitialStateRow));
      const slimMessages = messages.map((message) => slimInitialPacket(message as InitialStateRow));
      const rawNodes = await loadInitialMapNodes(
        getNodes, network, observer, [...packets, ...messages], region, signal,
      );
      const nodes = rawNodes.map((node) => slimInitialNode(node as InitialStateRow));
      const regionNodeIds = new Set(nodes.map((node) => String(node['node_id']).toUpperCase()));
      const viableLinks = selectInitialViableLinks(
        rawViableLinks.filter((link) => (
          ['ukmesh', 'test'].every((scope) => policy.classify({ network: scope,
            rxNodeId: link.node_a_id, srcNodeId: link.node_b_id, pathHashes: null, pathHashSizeBytes: null }).visibilityOk)
          && (!region || (regionNodeIds.has(link.node_a_id.toUpperCase())
            && regionNodeIds.has(link.node_b_id.toUpperCase())))
        )),
        WS_INITIAL_STATE_MAX_VIABLE_LINKS,
      );
      const entry: InitialStateEntry = {
        ts: Date.now(),
        generation: policy.currentGeneration,
        nodes,
        packets: slimPackets,
        messages: slimMessages,
        viableLinks,
      };
      snapshotWeights.set(entry, await measureSnapshotWeight(entry, signal));
      const current = await loadCurrentPublicPrivacyPolicy();
      signal.throwIfAborted();
      if (!current || current.currentGeneration !== entry.generation) throw new Error('WS_INITIAL_STATE_POLICY_CHANGED');
      initialStateCache.set(key, entry);
      return entry;
    } finally {
      initialStateInflight.delete(key);
    }
  })();

  initialStateInflight.set(key, promise);
  return promise;
}

export type ClientScope = {
  network?: string;
  observer?: string;
  region?: string;
  nodeIds: Set<string>;
};

function normalizeObserver(value: string | null): string | undefined {
  const trimmed = String(value ?? '').trim().toLowerCase();
  return trimmed && /^[0-9a-f]{64}$/.test(trimmed) ? trimmed : undefined;
}

function cacheKey(network?: string, observer?: string): string {
  return `${network ?? 'all'}|${observer ?? 'all'}`;
}

async function getCachedViableLinks(
  network: string | undefined,
  observer: string | undefined,
  signal: AbortSignal,
  generation = 0,
  region?: string,
) {
  const key = `${cacheKey(network, observer)}:${generation}${region ? `:region-${region}` : ''}`;
  const cached = viableLinksCache.get(key);
  if (cached && (Date.now() - cached.ts) < VIABLE_LINK_CACHE_TTL_MS) return cached.data;
  const data = await getViableLinks(network, observer, signal, region);
  const entry = { ts: Date.now(), data };
  snapshotWeights.set(entry, await measureSnapshotWeight(entry, signal));
  signal.throwIfAborted();
  viableLinksCache.set(key, entry);
  return data;
}

export function packetMatchesScope(packet: Partial<LivePacket>, scope: ClientScope): boolean {
  if (scope.region && packet.regionScope !== `#${scope.region}`) return false;
  if (scope.network && packet.network && !networkMatchesScope(packet.network, scope.network)) return false;
  if (!scope.network && !scope.observer && packet.network === 'test') return false;
  if (scope.observer) {
    // rxNodeId is a hex public key — always lowercase; no allocation needed
    return (packet.rxNodeId ?? '') === scope.observer;
  }
  return true;
}

function nodeMatchesScope(nodeId: string | undefined, scope: ClientScope): boolean {
  if (!nodeId) return false;
  // IDs are pre-normalised to lowercase at broadcast time; no allocation needed
  if (!scope.region && scope.observer && nodeId === scope.observer) return true;
  return scope.nodeIds.has(nodeId);
}

export function shouldSendMessage(msg: WSMessage, scope: ClientScope): boolean {
  if (msg.type === 'packet') {
    return packetMatchesScope(msg.data as Partial<LivePacket>, scope);
  }

  if (msg.type === 'node_update') {
    const data = msg.data as { nodeId?: string; network?: string; observerId?: string };
    if (scope.network && data.network && !networkMatchesScope(data.network, scope.network)) return false;
    if (!scope.network && !scope.observer && data.network === 'test') return false;
    if (!scope.region && !scope.network && !scope.observer) return true;
    if (scope.observer && data.observerId && data.observerId !== scope.observer && !nodeMatchesScope(data.nodeId, scope)) {
      return false;
    }
    return nodeMatchesScope(data.nodeId, scope);
  }

  if (msg.type === 'node_upsert') {
    const data = msg.data as { node_id?: string; network?: string; observer_id?: string };
    if (scope.network && data.network && !networkMatchesScope(data.network, scope.network)) return false;
    if (!scope.network && !scope.observer && data.network === 'test') return false;
    if (!scope.region && !scope.network && !scope.observer) return true;
    if (scope.region) return nodeMatchesScope(data.node_id, scope);
    if (scope.observer) {
      if (data.observer_id && data.observer_id === scope.observer) return true;
      if (data.observer_id && data.observer_id !== scope.observer && !nodeMatchesScope(data.node_id, scope)) {
        return false;
      }
    }
    return nodeMatchesScope(data.node_id, scope);
  }

  if (msg.type === 'link_update') {
    const data = msg.data as { node_a_id?: string; node_b_id?: string };
    return scope.region
      ? nodeMatchesScope(data.node_a_id, scope) && nodeMatchesScope(data.node_b_id, scope)
      : nodeMatchesScope(data.node_a_id, scope) || nodeMatchesScope(data.node_b_id, scope);
  }

  return true;
}

export function trackScopedNodes(msg: WSMessage, scope: ClientScope): void {
  // Packet endpoints are not evidence of Phase A relay membership.
  if (scope.region) return;
  if (msg.type === 'packet') {
    // rxNodeId/srcNodeId are hex public keys — always lowercase
    const data = msg.data as Partial<LivePacket>;
    if (data.rxNodeId)  scope.nodeIds.add(data.rxNodeId);
    if (data.srcNodeId) scope.nodeIds.add(data.srcNodeId);
    return;
  }

  if (msg.type === 'node_upsert') {
    // node_id is pre-normalised to lowercase at broadcast time
    const data = msg.data as { node_id?: string };
    if (data.node_id) scope.nodeIds.add(data.node_id);
  }
}

export function initWebSocketServer(
  httpServer: Server,
  pathOptions: Omit<Parameters<typeof subscribeLive>[0], 'onLive'> = {},
): WebSocketServer {
  const ALLOWED_ORIGINS = (process.env['ALLOWED_ORIGINS'] ?? '')
    .split(',')
    .map(s => s.trim())
    .filter(Boolean);
  const initialStateGate = new BoundedAsyncGate(
    WS_INITIAL_STATE_CONCURRENCY,
    WS_INITIAL_STATE_QUEUE_MAX,
  );
  let pendingHandshakes = 0;
  const connectionsByPeer = new Map<string, number>();
  const handshakeWindows = new Map<string, { startedAt: number; count: number }>();
  const pendingHandshakeTimers = new WeakMap<IncomingMessage['socket'], NodeJS.Timeout>();
  const missedPongs = new WeakMap<WebSocket, number>();

  const releasePendingHandshake = (req: IncomingMessage): void => {
    const timer = pendingHandshakeTimers.get(req.socket);
    if (!timer) return;
    clearTimeout(timer);
    pendingHandshakeTimers.delete(req.socket);
    pendingHandshakes = Math.max(0, pendingHandshakes - 1);
  };

  // Pre-warm the initial state cache for common networks at startup so the
  // first connecting client doesn't pay the cold DB cost.
  const WARMUP_NETWORKS = (process.env['WARMUP_NETWORKS'] ?? '')
    .split(',').map(s => s.trim()).filter(Boolean);

  const warmInitialState = () => {
    for (const net of WARMUP_NETWORKS) {
      initialStateGate.run(() => fetchInitialState(net, undefined)).catch(() => { /* best-effort */ });
    }
  };

  const journal = createPacketJournal(query, loadCurrentPublicPrivacyPolicy, async () =>
    (await Promise.all([getNodePrivacyRows('ukmesh'), getNodePrivacyRows('test')])).flat());
  const starts = new WeakMap<IncomingMessage, { cursor: string; expired: boolean }>();
  const wss = new WebSocketServer({
    server: httpServer,
    path: '/ws',
    maxPayload: WS_MAX_PAYLOAD_BYTES,
    verifyClient: (info, done) => {
      const origin = info.origin;
      if (origin && !ALLOWED_ORIGINS.includes(origin)) {
        websocketAdmissionsTotal.inc({ outcome: 'origin_denied' });
        done(false, 403, 'Forbidden');
        return;
      }
      try {
        const reqUrl = new URL(info.req.url ?? '/', 'http://localhost');
        resolvePublicNetworkScope(reqUrl.searchParams.get('network'), info.req.headers);
        const regions = reqUrl.searchParams.getAll('region');
        parseRegionFilter(regions.length > 1 ? regions : regions[0]);
      } catch (error) {
        if (error instanceof InvalidPublicNetworkScopeError) {
          websocketAdmissionsTotal.inc({ outcome: 'scope_denied' });
          done(false, 400, 'Invalid network scope');
          return;
        }
        if (!(error instanceof PublicAllScopeForbiddenError) && !(error instanceof ApiInputError)) throw error;
        websocketAdmissionsTotal.inc({ outcome: 'scope_denied' });
        done(false, 400, error.message);
        return;
      }
      const peer = trustedClientIp(info.req);
      const now = Date.now();
      if (handshakeWindows.size >= 4_096 && !handshakeWindows.has(peer)) {
        const oldest = handshakeWindows.keys().next().value as string | undefined;
        if (oldest) handshakeWindows.delete(oldest);
      }
      let peerWindow = handshakeWindows.get(peer);
      if (!peerWindow || now - peerWindow.startedAt >= 60_000) {
        peerWindow = { startedAt: now, count: 0 };
        handshakeWindows.set(peer, peerWindow);
      }
      peerWindow.count += 1;
      if (
        peerWindow.count > WS_HANDSHAKES_PER_IP_PER_MINUTE
        || (connectionsByPeer.get(peer) ?? 0) >= WS_MAX_CONNECTIONS_PER_IP
      ) {
        websocketAdmissionsTotal.inc({ outcome: 'rate_limited' });
        done(false, 429, 'Too Many Requests', { 'Retry-After': '5' });
        return;
      }
      const admission = websocketAdmissionDecision(
        { activeConnections: wss.clients.size, pendingHandshakes },
        {
          maxConnections: WS_MAX_CONNECTIONS,
          maxPendingHandshakes: WS_MAX_PENDING_HANDSHAKES,
        },
      );
      if (!admission.allowed) {
        websocketAdmissionsTotal.inc({ outcome: 'capacity_denied' });
        done(false, admission.statusCode, admission.reason, { 'Retry-After': '5' });
        return;
      }
      const params = new URL(info.req.url ?? '/', 'http://localhost').searchParams;
      const cursor = params.get('cursor');
      if (cursor !== null && (!validPacketCursor(cursor) || params.getAll('cursor').length > 1)) {
        done(false, 400, 'Invalid packet cursor');
        return;
      }
      pendingHandshakes += 1;
      const timer = setTimeout(() => {
        releasePendingHandshake(info.req);
        if (!info.req.socket.destroyed) done(false, 503, 'Packet journal temporarily unavailable');
      }, 10_000);
      timer.unref();
      pendingHandshakeTimers.set(info.req.socket, timer);
      const accept = () => {
        websocketAdmissionsTotal.inc({ outcome: 'accepted' });
        done(true);
      };
      if (params.get('control_only') === '1' && params.get('initial_state') === '0') {
        accept();
        return;
      }
      // Capture the starting position before the upgrade can be observed by a publisher.
      void packetCursorBounds(query).then(({ head, floor }) => {
        if (info.req.socket.destroyed || !pendingHandshakeTimers.has(info.req.socket)) return;
        starts.set(info.req, { cursor: cursor ?? head,
          expired: cursor !== null && (BigInt(cursor) < BigInt(floor) || BigInt(cursor) > BigInt(head)) });
        accept();
      }, () => {
        if (!pendingHandshakeTimers.has(info.req.socket)) return;
        releasePendingHandshake(info.req);
        if (!info.req.socket.destroyed) done(false, 503, 'Packet journal temporarily unavailable');
      });
    },
  });

  if (WARMUP_NETWORKS.length > 0) {
    const warmup = setTimeout(warmInitialState, 10_000).unref();
    // After startup the first reader refreshes an expired snapshot. The
    // full-day message read used to run every minute even with no readers.
    wss.once('close', () => clearTimeout(warmup));
  }

  const clientScopes = new Map<WebSocket, ClientScope>();
  const controlOnly = new WeakSet<WebSocket>();
  const disconnectSlowClient = (client: WebSocket, reason: string) => {
    console.warn(`[ws] disconnecting slow client: ${reason}`);
    client.terminate();
  };

  wss.on('connection', async (ws: WebSocket, req: IncomingMessage) => {
    releasePendingHandshake(req);
    const peer = trustedClientIp(req);
    connectionsByPeer.set(peer, (connectionsByPeer.get(peer) ?? 0) + 1);
    ws.once('close', () => {
      const remaining = Math.max(0, (connectionsByPeer.get(peer) ?? 1) - 1);
      if (remaining === 0) connectionsByPeer.delete(peer);
      else connectionsByPeer.set(peer, remaining);
    });
    missedPongs.set(ws, 0);
    ws.on('pong', () => missedPongs.set(ws, 0));
    console.log('[ws] client connected, total:', wss.clients.size);
    websocketClients.set(wss.clients.size);

    // Derive scope from query params (?network=teesside&observer=<pubkey>)
    const reqUrl  = new URL(req.url ?? '/', 'http://localhost');
    const network = resolvePublicNetworkScope(reqUrl.searchParams.get('network'), req.headers);
    const observer = normalizeObserver(reqUrl.searchParams.get('observer'));
    const region = parseRegionFilter(reqUrl.searchParams.get('region'));
    const scope: ClientScope = {
      network,
      observer,
      region,
      nodeIds: new Set<string>(),
    };
    clientScopes.set(ws, scope);
    const start = starts.get(req);
    if (!start) controlOnly.add(ws);
    const snapshotCursor = reqUrl.searchParams.get('packet_cursor') === '1' ? start?.cursor : undefined;
    if (start?.expired) {
      ws.once('close', () => { clientScopes.delete(ws); websocketClients.set(wss.clients.size); });
      ws.close(4009, 'packet cursor expired; refresh snapshot');
      return;
    }

    // Install cleanup before initial-state work can reject, close the socket,
    // or outlive a client that disconnects during the database read.
    ws.on('close', () => {
      clientScopes.delete(ws);
      websocketClients.set(wss.clients.size);
      console.log('[ws] client disconnected, total:', wss.clients.size);
    });
    ws.on('error', (err) => {
      console.error('[ws] client error', err.message);
    });

    // Synthetic handshake probes explicitly opt out of the expensive initial
    // state. The WebSocket control-frame ping/pong still proves the full HTTP
    // upgrade and bidirectional socket path without touching PostgreSQL.
    const skipInitialState = reqUrl.searchParams.get('initial_state') === '0';
    const columnInitialState = reqUrl.searchParams.get(INITIAL_STATE_FORMAT_PARAMETER) === INITIAL_STATE_COLUMNS_FORMAT;
    if (skipInitialState) {
      // No application payload is required for a control-frame probe.
    } else if (WS_INITIAL_STATE_ENABLED) {
      // Send initial state: served from cache so concurrent connects don't exhaust the DB pool.
      try {
        const entry = await initialStateGate.run(
          () => fetchInitialState(network, observer, region),
        );
        if (!columnInitialState && initialStateEstimateExceedsLimit(entry)) {
          console.warn('[ws] initial state estimate exceeds configured limit', {
            network,
            observer,
            nodes: entry.nodes.length,
            packets: entry.packets.length,
            messages: entry.messages.length,
            viableLinks: entry.viableLinks.length,
          });
          ws.close(1013, 'initial state is temporarily unavailable');
          return;
        }
        const { nodes, packets, messages, viableLinks } = entry;
        for (const node of nodes) {
          const nodeId = String((node as { node_id?: string }).node_id ?? '').toLowerCase();
          if (nodeId) scope.nodeIds.add(nodeId);
        }
        for (const packet of region ? [] : packets) {
          const rxNodeId = String((packet as { rx_node_id?: string }).rx_node_id ?? '').toLowerCase();
          const srcNodeId = String((packet as { src_node_id?: string }).src_node_id ?? '').toLowerCase();
          if (rxNodeId) scope.nodeIds.add(rxNodeId);
          if (srcNodeId) scope.nodeIds.add(srcNodeId);
        }
        const initMsg = {
          type: 'initial_state' as const,
          data: { nodes, packets, messages, viable_links: viableLinks },
          ts: Date.now(),
        };
        const serialized = JSON.stringify({ ...(columnInitialState ? encodeInitialStateColumns(initMsg) : initMsg), cursor: snapshotCursor });
        if (Buffer.byteLength(serialized) > WS_INITIAL_STATE_MAX_BYTES) {
          ws.close(1013, 'initial state is temporarily unavailable');
          return;
        }
        const current = await loadCurrentPublicPrivacyPolicy();
        if (!current || current.currentGeneration !== entry.generation) throw new Error('WS_INITIAL_STATE_POLICY_CHANGED');
        if (ws.readyState === WebSocket.OPEN) ws.send(serialized);
      } catch (err) {
        console.error('[ws] initial state error', (err as Error).message);
        ws.close(
          1013,
          err instanceof BoundedTaskQueueFullError
            ? 'initial state is busy'
            : 'initial state is temporarily unavailable',
        );
      }
    } else {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          type: 'initial_state', cursor: snapshotCursor,
          data: { nodes: [], packets: [], messages: [], viable_links: [] },
          ts: Date.now(),
        } satisfies WSMessage));
      }
    }
    if (ws.readyState === WebSocket.OPEN && start) {
      const remove = journal.add(start.cursor, messages => {
        if (ws.readyState !== WebSocket.OPEN || ws.bufferedAmount > WS_MAX_BUFFERED_BYTES) return false;
        const lines: string[] = [];
        let bytes = 0;
        const send = () => {
          if (!lines.length) return;
          const count = lines.length;
          ws.send(lines.join('\n'), error => {
            publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: error ? 'write_failed' : 'written' }, count);
            if (error) ws.terminate();
          });
          lines.length = 0;
          bytes = 0;
        };
        for (const message of messages) {
          if (!shouldSendMessage(message, scope)) continue;
          trackScopedNodes(message, scope);
          const line = JSON.stringify(message);
          const length = Buffer.byteLength(line) + 1;
          if (bytes + length > WS_MAX_QUEUE_BYTES) send();
          lines.push(line);
          bytes += length;
        }
        send();
        return true;
      }, () => ws.close(4009, 'packet cursor expired; refresh snapshot'));
      ws.once('close', remove);
    }
  });
  wss.once('close', () => { void journal.close(); });

  const heartbeatTimer = setInterval(() => {
    for (const client of wss.clients) {
      if (client.readyState !== WebSocket.OPEN) continue;
      const missed = (missedPongs.get(client) ?? 0) + 1;
      if (missed > 2) {
        client.terminate();
        continue;
      }
      missedPongs.set(client, missed);
      client.ping();
    }
  }, WS_HEARTBEAT_INTERVAL_MS);
  heartbeatTimer.unref();
  wss.on('close', () => {
    clearInterval(heartbeatTimer);
  });

  const publicMessages = createPublicBatch<WSMessage>({
    maxItems: 10_000, maxBytes: WS_MAX_QUEUE_BYTES,
    loadPolicy: loadCurrentPublicPrivacyPolicy,
    refused: (outcome, count) => publicLiveOutcomesTotal.inc({ phase: 'ws', outcome }, count),
    deliver: (items, policy) => {
      // Query once for the captured broadcast batch, classify each event once,
      // then fan out synchronously. No stale per-client queues survive a fence.
      const authorized: Array<{ message: WSMessage; serialized: string; bytes: number }> = [];
      for (const item of items) {
        const message = authorizePublicWsMessage(item, policy);
        publicLiveOutcomesTotal.inc({ phase: 'ws', outcome: message ? 'authorized' : 'private' });
        if (message) {
          const serialized = JSON.stringify(message);
          authorized.push({ message, serialized, bytes: Buffer.byteLength(serialized) });
        }
      }
      for (const client of wss.clients) {
        if (client.readyState !== WebSocket.OPEN || controlOnly.has(client)) continue;
        const scope = clientScopes.get(client);
        const lines: string[] = [];
        let bytes = 0, packets = 0;
        for (const item of authorized) {
          if (scope && !shouldSendMessage(item.message, scope)) continue;
          if (scope) trackScopedNodes(item.message, scope);
          if (item.message.type === 'packet') packets++;
          lines.push(item.serialized); bytes += item.bytes + 1;
        }
        if (!lines.length) continue;
        if (client.bufferedAmount > WS_MAX_BUFFERED_BYTES || bytes > WS_MAX_QUEUE_BYTES) {
          if (packets) publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: 'slow_client' }, packets);
          disconnectSlowClient(client, 'public live delivery exceeded the bounded socket budget');
          continue;
        }
        client.send(lines.join('\n'), error => {
          if (packets) publicLiveOutcomesTotal.inc({ phase: 'socket_packet', outcome: error ? 'write_failed' : 'written' }, packets);
        });
      }
    },
  });
  wss.once('close', () => { void publicMessages.close(); });

  const unsubscribe = subscribeLive({
    ...pathOptions,
    onLive(messageStr) {
      if (wss.clients.size === 0) return;
      let message: WSMessage;
      try { message = JSON.parse(messageStr) as WSMessage; } catch { return; }
      if (message.type === 'packet' && (message as WSMessage & { journalled?: boolean }).journalled) return;
      if (message.type === 'packet') publicLiveOutcomesTotal.inc({ phase: 'redis_packet', outcome: 'received' });
      if (LOG_WS_PACKETS && message.type === 'packet') {
        console.log('[ws-sub] received packet:', (message.data as LivePacket)?.packetHash);
      }
      publicMessages.enqueue(message, Buffer.byteLength(messageStr));
    },
  });
  wss.once('close', unsubscribe);

  return wss;
}

export async function closeWebSocketServer(wss: WebSocketServer): Promise<void> {
  for (const client of wss.clients) client.close(1001, 'server restart');
  const deadline = Date.now() + 5_000;
  while (wss.clients.size > 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  for (const client of wss.clients) client.terminate();
  await new Promise<void>((resolve) => {
    wss.close(() => resolve());
  });
  websocketClients.set(0);
}
