import { mapStageDuration } from '../../metrics/nodes.js';
import { API_CACHE_POLICIES } from '../cachePolicies.js';
import type { Request, Response, Router } from 'express';
import { BoundedTtlMap } from '../../cache/boundedTtlMap.js';
import { createReadBatcher } from '../../cache/readBatch.js';
import { resolvePublicNetworkScope } from '../../http/requestScope.js';
import { PreparedJson, publicJson, PUBLIC_REVALIDATE } from '../../http/publicJson.js';
import type { NetworkFilters } from '../../platform/query/networkFilters.js';
import { normalizeObserverQuery } from '../utils/observer.js';
import { isPrivateNode, redactPrivateNode } from '../../privacy/privateNode.js';
import { parseRegionFilter } from '../../regions/filter.js';
import type { NodeRepository } from '../../repositories/nodes.js';
import type { GetNodesOptions } from '../../repositories/nodeReads.js';
import {
  PublicMapInputError,
  encodePublicMapCursor,
  fitPublicMapRowsToByteBudget,
  parsePublicMapCursor,
  parsePublicMapFields,
  parsePublicMapLimit,
  parsePublicMapQuery,
  parsePublicMapSnapshot,
} from '../../nodes/publicMap.js';
import {
  parseBoundedInteger,
  parseEnum,
  parseHexIdentifier,
} from '../utils/input.js';

type NodeRecord = {
  node_id: string;
  lat?: number | null;
  lon?: number | null;
  role?: number | null;
  name?: string | null;
};

type GetNodesFn = (
  network?: string,
  observer?: string,
  fields?: 'full' | 'slim',
  signal?: AbortSignal,
  region?: string,
  options?: GetNodesOptions,
) => Promise<NodeRecord[]>;
type GetNodeHistoryFn = (nodeId: string, hours: number, network: string) => Promise<Record<string, unknown>[]>;
type GetNodeAdvertsFn = (publicKey: string, hours: number, limit: number, network: string) => Promise<unknown>;
type GetTopAdvertingRepeatersFn = (hours: number, limit: number, network: string) => Promise<unknown[]>;
type RequireLocalOnlyFn = (req: Request, res: Response) => boolean;

// Keep typed names out of access-log URLs. A literal comma would also allow
// two duplicate headers folded into one, so require it to be percent-encoded.
const MAP_SEARCH_HEADER = 'X-Map-Search';
function readMapSearch(header: string | undefined, query: unknown): string | undefined {
  if (header === undefined) return parsePublicMapQuery(query);
  if (query !== undefined || header.length > 1440 || header.includes(',')) {
    throw new PublicMapInputError('Provide a single map search');
  }
  let decoded: string;
  try {
    decoded = decodeURIComponent(header);
  } catch {
    throw new PublicMapInputError('Map search encoding is invalid');
  }
  const search = parsePublicMapQuery(decoded);
  if (!search) throw new PublicMapInputError('Map search is empty');
  return search;
}

/** Top-adverting repeater list is public and changes slowly — 1h in-memory cache. */
const TOP_ADVERTS_CACHE_TTL_MS = API_CACHE_POLICIES.topAdvertsCache.ttlMs;

type InferredMultibyteNode = {
  node_id: string;
  name: string;
  lat: number;
  lon: number;
  last_seen: string;
  is_online: boolean;
  role: number;
  inferred_prefix: string;
  inferred_hash_size_bytes: number;
  inferred_observations: number;
  inferred_packet_count: number;
  inferred_prev_name?: string | null;
  inferred_next_name?: string | null;
};

type InferredActiveResponse = {
  inferredNodes: InferredMultibyteNode[];
  inferredActiveNodeIds: string[];
};

const MAX_INFERRED_PACKET_ROWS = 100_000;
const MAX_INFERRED_NODES = 2_000;
const MAX_INFERRED_ACTIVE_NODE_IDS = 5_000;

type NodesRouteDeps = {
  getNodes: GetNodesFn;
  getNodeHistory: GetNodeHistoryFn;
  getNodeAdverts: GetNodeAdvertsFn;
  getTopAdvertingRepeaters: GetTopAdvertingRepeatersFn;
  nodeRepository: NodeRepository;
  requireLocalOnly: RequireLocalOnlyFn;
  networkFilters: (network?: string, observer?: string, opts?: { region?: string }) => NetworkFilters;
  getPublicVisibilityGeneration: () => Promise<number>;
  inferredNodesCache: Map<string, { ts: number; data: unknown }>;
  inferredNodesInflight: Map<string, Promise<unknown>>;
  inferredNodesCacheTtlMs: number;
  nodeLinksCache: Map<string, { ts: number; data: unknown }>;
  nodeLinksInflight: Map<string, Promise<unknown>>;
  nodeLinksCacheTtlMs: number;
  nodesLimiter: ReturnType<typeof import('express-rate-limit').rateLimit>;
};

// Give concurrent first-page and history requests a short window to share the
// full result transfer and encoding. Dispatch immediately once eight join.
const LARGE_READ_ADMISSION_MS = 8;
const LARGE_READ_BATCH_SIZE = 8;

export function registerNodeRoutes(router: Router, deps: NodesRouteDeps): () => void {
  let closed = false;
  const topAdvertsCache = new BoundedTtlMap<string, { ts: number; data: unknown[] }>(API_CACHE_POLICIES.topAdvertsCache);
  const topAdvertsInflight = new Map<string, Promise<unknown[]>>();
  const mapReads = createReadBatcher<Readonly<{
    payload: ReturnType<typeof PreparedJson>; snapshot: string; complete: boolean;
  }>>(value => value, LARGE_READ_ADMISSION_MS);
  const historyReads = createReadBatcher<ReturnType<typeof PreparedJson>>(value => value, LARGE_READ_ADMISSION_MS);
  const {
    getNodes,
    getNodeHistory,
    getNodeAdverts,
    getTopAdvertingRepeaters,
    nodeRepository,
    requireLocalOnly,
    networkFilters,
    getPublicVisibilityGeneration,
    inferredNodesCache,
    inferredNodesInflight,
    inferredNodesCacheTtlMs,
    nodeLinksCache,
    nodeLinksInflight,
    nodeLinksCacheTtlMs,
    nodesLimiter,
  } = deps;

  router.get('/local/test-diagnostics', async (req, res) => {
    try {
      if (!requireLocalOnly(req, res)) return;
      const [nodes, diagnostics] = await Promise.all([
        getNodes('test'),
        nodeRepository.loadTestDiagnostics(),
      ]);

      res.json({
        network: 'test',
        nodes,
        ...diagnostics,
      });
    } catch (err) {
      console.error('[api] GET /local/test-diagnostics', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes', nodesLimiter, async (req, res) => {
    const region = parseRegionFilter(req.query['region']);
    const fields = parseEnum(req.query['fields'], {
      name: 'fields',
      values: ['slim', 'full'] as const,
      defaultValue: 'full',
    })!;
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      const observer = normalizeObserverQuery(req.query['observer']);
      await publicJson(res, getPublicVisibilityGeneration, async () => {
        const nodes = region
          ? await getNodes(network, observer, fields, undefined, region, { mapVisible: true })
          : await getNodes(network, observer, fields, undefined, undefined, { mapVisible: true });
        return nodes.filter((node) => !isPrivateNode(node.name)).map(redactPrivateNode);
      });
    } catch (err) {
      console.error('[api] GET /nodes', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes/map', nodesLimiter, async (req, res) => {
    const region = parseRegionFilter(req.query['region']);
    const searchHeader = req.get(MAP_SEARCH_HEADER);
    res.vary(MAP_SEARCH_HEADER);
    if (searchHeader !== undefined) res.setHeader('Cache-Control', 'no-store');
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      const observer = normalizeObserverQuery(req.query['observer']);
      const filters = region
        ? networkFilters(network, observer, { region })
        : networkFilters(network, observer);
      const fields = parsePublicMapFields(req.query['fields']);
      const limit = parsePublicMapLimit(req.query['limit']);
      const cursor = parsePublicMapCursor(req.query['cursor']);
      const requestedSnapshot = req.query['snapshot'];
      // First-page callers can accept the same server-selected snapshot until dispatch.
      const fixedSnapshot = cursor === null && (requestedSnapshot == null || requestedSnapshot === '')
        ? null : parsePublicMapSnapshot(requestedSnapshot);
      const search = readMapSearch(searchHeader, req.query['q']);
      if (searchHeader !== undefined) res.setHeader('X-Map-Search-Applied', '1');
      const position = cursor === null ? 'first' : 'next';
      type AuthorityStage = 'initial_authority' | 'final_authority';
      const timer = (stage: AuthorityStage | 'request' | 'response_write' | 'dispatch_wait' | 'query_and_transfer' | 'encode') => mapStageDuration.startTimer({ page: position, stage });
      const finishRequest = timer('request');
      res.once('finish', () => finishRequest());
      let authorityStage: AuthorityStage = 'initial_authority';
      const readGeneration = async () => {
        const finish = timer(authorityStage);
        try { return await getPublicVisibilityGeneration(); }
        finally {
          finish();
          if (authorityStage === 'final_authority') {
            const finishDelivery = timer('response_write');
            res.once('finish', () => finishDelivery());
          }
          authorityStage = 'final_authority';
        }
      };
      await publicJson(res, readGeneration, async generation => {
        const key = JSON.stringify([generation, network, observer, region, fields, fixedSnapshot, cursor, limit, search]);
        const finishAdmission = timer('dispatch_wait');
        const result = await mapReads.run(key, async () => {
          finishAdmission();
          const finishQuery = timer('query_and_transfer');
          const snapshot = fixedSnapshot ?? new Date().toISOString();
          const raw = await nodeRepository.listPublicMapRows(fields, filters, snapshot, cursor, limit, search);
          finishQuery();
          const finishEncoding = timer('encode');
          const hasExtraRow = raw.length > limit;
          const fitted = fitPublicMapRowsToByteBudget(raw, limit);
          const rows = fitted.rows;
          const complete = !hasExtraRow && !fitted.truncatedByBytes;
          const nextCursor = complete || rows.length < 1
            ? null
            : encodePublicMapCursor(String(rows[rows.length - 1]!['node_id']));
          const page = { snapshot, nextCursor, complete, returned: rows.length, rowLimit: limit };
          // Keep cloneable PostgreSQL values inside the opaque representation.
          // Default delivery shares only its immutable, already-budgeted bytes.
          const payload = PreparedJson({ nodes: rows, page },
            `{"nodes":${fitted.jsonRows},"page":${JSON.stringify(page)}}`, value => structuredClone(value));
          finishEncoding();
          return Object.freeze({ payload, snapshot, complete });
        }, cursor === null ? LARGE_READ_BATCH_SIZE : undefined);
        res.setHeader('X-Map-Snapshot', result.snapshot);
        res.setHeader('X-Map-Complete', result.complete ? 'true' : 'false');
        return result.payload;
      }, search ? 'no-store' : PUBLIC_REVALIDATE);
    } catch (err) {
      if (err instanceof PublicMapInputError) {
        res.status(400).json({ error: err.message });
        return;
      }
      // Repository errors can include query parameters in their message.
      console.error('[api] GET /nodes/map', searchHeader !== undefined || req.query['q'] !== undefined
        ? 'Search failed' : (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes/top-adverts', nodesLimiter, async (req, res) => {
    // Privacy changes must take effect even when a browser revisits the URL.
    res.setHeader('Cache-Control', 'no-store');
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      const hours = parseBoundedInteger(req.query['hours'], {
        name: 'hours',
        min: 1,
        max: 168,
        defaultValue: 24,
      })!;
      const limit = parseBoundedInteger(req.query['limit'], {
        name: 'limit',
        min: 1,
        max: 25,
        defaultValue: 10,
      })!;
      await publicJson(res, getPublicVisibilityGeneration, async generation => {
        const cacheKey = `${network ?? 'all'}:${hours}:${limit}:v${generation}`;
        const cached = topAdvertsCache.get(cacheKey);
        if (cached && Date.now() - cached.ts < TOP_ADVERTS_CACHE_TTL_MS) {
          return cached.data;
        }
        let pending = topAdvertsInflight.get(cacheKey);
        if (!pending) {
          if (topAdvertsInflight.size >= 32) {
            throw new Error('TOP_ADVERTS_BUSY');
          }
          pending = (async () => {
            const rows = await getTopAdvertingRepeaters(hours, limit, network);
            if (await getPublicVisibilityGeneration() !== generation) {
              throw new Error('TOP_ADVERTS_PRIVACY_CHANGED');
            }
            const normalized = (rows as Array<Record<string, unknown>>).map((row) => ({
              ...row, adverts_in_window: Number(row.adverts_in_window ?? 0),
            }));
            if (!closed) topAdvertsCache.set(cacheKey, { ts: Date.now(), data: normalized });
            return normalized;
          })().finally(() => topAdvertsInflight.delete(cacheKey));
          topAdvertsInflight.set(cacheKey, pending);
        }
        return pending;
      }, 'no-store');
    } catch (err) {
      if (err instanceof Error && ['TOP_ADVERTS_PRIVACY_CHANGED', 'TOP_ADVERTS_BUSY', 'PUBLIC_VISIBILITY_CHANGED'].includes(err.message)) {
        res.status(503).json({ error: 'Public node data is temporarily unavailable; retry the request', retryable: true });
        return;
      }
      console.error('[api] GET /nodes/top-adverts', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/inferred-nodes', nodesLimiter, async (req, res) => {
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      const observer = normalizeObserverQuery(req.query['observer']);
      const scope = networkFilters(network, observer);
      await publicJson(res, getPublicVisibilityGeneration, async visibilityGeneration => {

        const inferredCacheKey = `${network ?? 'all'}:${observer ?? ''}:visibility-${visibilityGeneration}`;
        const inferredCached = inferredNodesCache.get(inferredCacheKey);
        if (inferredCached && Date.now() - inferredCached.ts < inferredNodesCacheTtlMs) {
          return inferredCached.data;
        }
        const existingWork = inferredNodesInflight.get(inferredCacheKey);
        if (existingWork) {
          if (inferredCached) {
            return inferredCached.data;
          }
          await existingWork;
          const refreshed = inferredNodesCache.get(inferredCacheKey);
          if (!refreshed) throw new Error('INFERRED_NODES_REFRESH_FAILED');
          return refreshed.data;
        }

        if (inferredNodesInflight.size >= 32) throw new Error('INFERRED_NODES_BUSY');

        let finishWork: () => void = () => {};
        const work = new Promise<void>((resolve) => {
          finishWork = resolve;
        });
        inferredNodesInflight.set(inferredCacheKey, work);
        const refresh = (async () => {
          try {
            const [visibleNodes, allNodeIds, packetsResult] = await Promise.all([
              getNodes(network, observer, 'slim').then((nodes) =>
              nodes.filter((node) => !isPrivateNode(node.name)).map(redactPrivateNode)),
              nodeRepository.listAllNodeIds(),
              nodeRepository.listInferredPackets(scope, MAX_INFERRED_PACKET_ROWS),
            ]);

            const exactNodes = visibleNodes.filter((node) =>
              node.role === undefined || node.role === 2,
            );
            const exactNodePrefixes = new Map<string, (typeof exactNodes)[number] | null>();
            for (const node of exactNodes) {
              if (typeof node.lat !== 'number' || typeof node.lon !== 'number') continue;
              const nodeId = node.node_id.toUpperCase();
              for (const prefixLength of [4, 6]) {
                const prefix = nodeId.slice(0, prefixLength);
                if (prefix.length !== prefixLength) continue;
                exactNodePrefixes.set(prefix, exactNodePrefixes.has(prefix) ? null : node);
              }
            }

            const inferredUnknowns = new Map<string, {
              prefix: string;
              hashSizeBytes: number;
              packetHashes: Set<string>;
              observations: number;
              latestSeen: string;
              sumLat: number;
              sumLon: number;
              prevNameCounts: Map<string, number>;
              nextNameCounts: Map<string, number>;
            }>();
            const inferredKnowns = new Map<string, {
              nodeId: string;
              packetHashes: Set<string>;
              observations: number;
              latestSeen: string;
            }>();

            const exactMatch = (pathHash: string) => {
              const normalized = pathHash.toUpperCase();
              return exactNodePrefixes.get(normalized) ?? null;
            };

            for (const row of packetsResult) {
              const pathHashes = Array.isArray(row.path_hashes) ? row.path_hashes : [];
              if (pathHashes.length < 3) continue;
              const hashSizeBytes = Number(row.path_hash_size_bytes ?? 0);
              if (hashSizeBytes < 2 || hashSizeBytes > 3) continue;

              for (let idx = 1; idx < pathHashes.length - 1; idx += 1) {
                const current = pathHashes[idx];
                const prev = pathHashes[idx - 1];
                const next = pathHashes[idx + 1];
                if (!current || !prev || !next) continue;
                if (current.length !== hashSizeBytes * 2) continue;

                const currentMatch = exactMatch(current);
                if (currentMatch) {
                  const key = currentMatch.node_id;
                  const existing = inferredKnowns.get(key) ?? {
                    nodeId: currentMatch.node_id,
                    packetHashes: new Set<string>(),
                    observations: 0,
                    latestSeen: row.time,
                  };
                  existing.packetHashes.add(row.packet_hash);
                  existing.observations += 1;
                  existing.latestSeen = existing.latestSeen > row.time ? existing.latestSeen : row.time;
                  inferredKnowns.set(key, existing);
                  continue;
                }

                const prevMatch = exactMatch(prev);
                const nextMatch = exactMatch(next);
                if (!prevMatch || !nextMatch) continue;

                const estimateLat = (Number(prevMatch.lat) + Number(nextMatch.lat)) / 2;
                const estimateLon = (Number(prevMatch.lon) + Number(nextMatch.lon)) / 2;
                const key = `${hashSizeBytes}:${current.toUpperCase()}`;
                const existing = inferredUnknowns.get(key) ?? {
                  prefix: current.toUpperCase(),
                  hashSizeBytes,
                  packetHashes: new Set<string>(),
                  observations: 0,
                  latestSeen: row.time,
                  sumLat: 0,
                  sumLon: 0,
                  prevNameCounts: new Map<string, number>(),
                  nextNameCounts: new Map<string, number>(),
                };

                existing.packetHashes.add(row.packet_hash);
                existing.observations += 1;
                existing.latestSeen = existing.latestSeen > row.time ? existing.latestSeen : row.time;
                existing.sumLat += estimateLat;
                existing.sumLon += estimateLon;
                const prevLabel = prevMatch.name?.trim() || prevMatch.node_id.slice(0, 8);
                const nextLabel = nextMatch.name?.trim() || nextMatch.node_id.slice(0, 8);
                existing.prevNameCounts.set(prevLabel, (existing.prevNameCounts.get(prevLabel) ?? 0) + 1);
                existing.nextNameCounts.set(nextLabel, (existing.nextNameCounts.get(nextLabel) ?? 0) + 1);
                inferredUnknowns.set(key, existing);
              }
            }

            const bestLabel = (counts: Map<string, number>): string | null => {
              let best: string | null = null;
              let bestCount = -1;
              for (const [label, count] of counts) {
                if (count > bestCount) {
                  best = label;
                  bestCount = count;
                }
              }
              return best;
            };

            const knownNodePrefixes = new Set<string>();
            for (const node of allNodeIds) {
              const nodeId = node.node_id.toUpperCase();
              if (nodeId.length >= 4) knownNodePrefixes.add(nodeId.slice(0, 4));
              if (nodeId.length >= 6) knownNodePrefixes.add(nodeId.slice(0, 6));
            }
            const inferredNodes: InferredMultibyteNode[] = Array.from(inferredUnknowns.values())
              .filter((entry) => entry.packetHashes.size >= 2
                && !knownNodePrefixes.has(entry.prefix.toUpperCase()))
              .map((entry) => ({
                node_id: `inferred:${entry.hashSizeBytes}:${entry.prefix}`,
                name: `Inferred ${entry.prefix}`,
                lat: entry.sumLat / entry.observations,
                lon: entry.sumLon / entry.observations,
                last_seen: new Date(entry.latestSeen).toISOString(),
                is_online: true,
                role: 2,
                inferred_prefix: entry.prefix,
                inferred_hash_size_bytes: entry.hashSizeBytes,
                inferred_observations: entry.observations,
                inferred_packet_count: entry.packetHashes.size,
                inferred_prev_name: bestLabel(entry.prevNameCounts),
                inferred_next_name: bestLabel(entry.nextNameCounts),
              }))
              .sort((a, b) => (
                b.inferred_packet_count - a.inferred_packet_count
                || b.inferred_observations - a.inferred_observations
                || b.last_seen.localeCompare(a.last_seen)
              ))
              .slice(0, MAX_INFERRED_NODES);
            const inferredActiveNodeIds = Array.from(inferredKnowns.values())
              .filter((entry) => entry.packetHashes.size >= 2)
              .sort((a, b) => (
                b.packetHashes.size - a.packetHashes.size
                || b.observations - a.observations
                || b.latestSeen.localeCompare(a.latestSeen)
              ))
              .map((entry) => entry.nodeId)
              .slice(0, MAX_INFERRED_ACTIVE_NODE_IDS);

            const payload: InferredActiveResponse = {
              inferredNodes,
              inferredActiveNodeIds,
            };
            if (await getPublicVisibilityGeneration() !== visibilityGeneration) throw new Error('PUBLIC_VISIBILITY_CHANGED');
            if (!closed) inferredNodesCache.set(inferredCacheKey, { ts: Date.now(), data: payload });
            return payload;
          } finally {
            inferredNodesInflight.delete(inferredCacheKey);
            finishWork();
          }
        })();
        if (inferredCached) {
          void refresh.catch(error => console.error('[api] inferred refresh failed:', (error as Error).message));
          return inferredCached.data;
        }
        return refresh;
      });
    } catch (err) {
      console.error('[api] GET /inferred-nodes', (err as Error).message);
      if (!res.headersSent) res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes/:id/links', async (req, res) => {
    const region = parseRegionFilter(req.query['region']);
    const id = parseHexIdentifier(req.params['id'], {
      name: 'node ID',
      minLength: 64,
      maxLength: 64,
    });
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      const filters = region ? networkFilters(network, undefined, { region }) : networkFilters(network);
      await publicJson(res, getPublicVisibilityGeneration, async generation => {
        const cacheKey = `${network}:${id.toUpperCase()}${region ? `:region-${region}` : ''}:v${generation}`;
        const cached = nodeLinksCache.get(cacheKey);
        if (cached && Date.now() - cached.ts < nodeLinksCacheTtlMs) {
          return cached.data;
        }
        const loadLinks = () => nodeRepository.listNodeLinks(id, filters);
        let inflight = nodeLinksInflight.get(cacheKey);
        if (!inflight) {
          if (nodeLinksInflight.size >= 32) throw new Error('NODE_LINKS_BUSY');
          const tracked = loadLinks()
            .then(async (rows) => {
              if (await getPublicVisibilityGeneration() !== generation) throw new Error('PUBLIC_VISIBILITY_CHANGED');
              if (!closed) nodeLinksCache.set(cacheKey, { ts: Date.now(), data: rows });
              return rows;
            })
            .finally(() => {
              if (nodeLinksInflight.get(cacheKey) === tracked) nodeLinksInflight.delete(cacheKey);
            });
          inflight = tracked;
          nodeLinksInflight.set(cacheKey, tracked);
        }
        if (cached) {
          res.setHeader('Warning', '110 - "Response is stale"');
          void inflight.catch(error => console.error('[api] links refresh failed:', (error as Error).message));
          return cached.data;
        }
        return inflight;
      });
    } catch (err) {
      console.error('[api] GET /nodes/:id/links', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes/:id/history', async (req, res) => {
    const id = parseHexIdentifier(req.params['id'], {
      name: 'node ID',
      minLength: 64,
      maxLength: 64,
    });
    const hours = parseBoundedInteger(req.query['hours'], {
      name: 'hours',
      defaultValue: 24,
      min: 1,
      max: 672,
    });
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      await publicJson(res, getPublicVisibilityGeneration, generation => historyReads.run(
        JSON.stringify([generation, id, hours, network]), async () => {
          const rows = await getNodeHistory(id, hours, network);
          const value = rows.map(({ time, src_node_id, hop_count, rssi, snr }) => ({
            time, src_node_id, hop_count, rssi, snr,
          }));
          return PreparedJson(value, JSON.stringify(value), item => structuredClone(item));
        },
        LARGE_READ_BATCH_SIZE,
      ));
    } catch (err) {
      console.error('[api] GET /nodes/:id/history', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  router.get('/nodes/:id/adverts', async (req, res) => {
    const publicKey = parseHexIdentifier(req.params['id'], {
      name: 'public key',
      minLength: 64,
      maxLength: 64,
    });
    const hours = parseBoundedInteger(req.query['hours'], {
      name: 'hours',
      defaultValue: 24,
      min: 1,
      max: 672,
    });
    try {
      const network = resolvePublicNetworkScope(req.query['network'], req.headers);
      await publicJson(res, getPublicVisibilityGeneration, () => getNodeAdverts(publicKey, hours, 100, network));
    } catch (err) {
      console.error('[api] GET /nodes/:id/adverts', (err as Error).message);
      res.status(500).json({ error: 'Internal server error' });
    }
  });
  return () => {
    closed = true;
    mapReads.close(); historyReads.close();
    topAdvertsCache.shutdown(); topAdvertsCache.clear(); topAdvertsInflight.clear();
  };
}
