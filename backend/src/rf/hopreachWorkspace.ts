import { buildPacketScopeClause, buildPublicPacketPrivacyClause, buildScopePlaceholders } from '../db/readScope.js';
import { publicRfRepeaterWhere, type RfQuery } from './visibility.js';

const DIRECTORY_LIMIT = 5_000;
const PACKET_LIMIT = 4_800;
const MAX_RECEPTION_ROWS = 256;
const LIVENESS_MS = 300_000;
export const HOPREACH_REPEATER_KEY = /^[0-9a-f]{64}$/i;
export const REPLAY_HASH = /^[0-9a-f]{16}$/i;

type Network = 'ukmesh' | 'test';
export type HopReachRepeater = {
  public_key: string;
  name: string | null;
  lat: number;
  lon: number;
  last_heard: Date | null;
  first_seen: Date | null;
  advert_count: number | null;
};
type PacketRow = {
  timestamp: Date;
  hash: string;
  sender: string | null;
  observer: string | null;
  route_type: number | null;
  region_scope: string | null;
  frame_bytes: number | null;
  hash_size: number | null;
  hop_count: number | null;
  rssi: number | null;
  snr: number | null;
  canonical_path: { nodeId?: string | null; ambiguous?: boolean }[] | null;
};

export function replayPacketMetadata(row: PacketRow, directory: ReadonlyMap<string, HopReachRepeater>) {
  const visibleKey = (key: string | null | undefined) => {
    const id = key?.toLowerCase();
    return id && directory.has(id) ? id : null;
  };
  const path = Array.isArray(row.canonical_path)
    ? row.canonical_path.map(hop => hop?.ambiguous ? null : visibleKey(hop?.nodeId))
    : [];
  const frameBytes = row.frame_bytes;
  const hasTransport = row.route_type === 0 || row.route_type === 3;
  const hashSize = row.hash_size;
  const count = row.hop_count;
  const pathBytes = count != null && hashSize != null ? count * hashSize : null;
  const payloadLen = frameBytes != null && pathBytes != null ? frameBytes - 2 - (hasTransport ? 4 : 0) - pathBytes : null;
  return {
    hash: row.hash.toLowerCase(),
    timestamp: row.timestamp,
    observer_id: visibleKey(row.observer),
    src_node_id: visibleKey(row.sender),
    route_type: row.route_type,
    region: /^#[a-z0-9_-]{1,24}$/i.test(row.region_scope ?? '') ? row.region_scope : null,
    rssi: row.rssi,
    snr: row.snr,
    resolved_path: path.every(hop => hop !== null) ? path : [],
    frame_bytes: frameBytes,
    frame: payloadLen != null && payloadLen >= 0 && hashSize != null && count != null
      ? { hasTransport, hashSize, hashCount: count, payloadLen: Math.max(1, payloadLen), pathBytes, routeType: row.route_type }
      : null,
  };
}

export function createHopReachWorkspaceReader(query: RfQuery, network: Network) {
  const eligible = publicRfRepeaterWhere(network);
  let directory: { generation: number; until: number; nodes: Promise<Map<string, HopReachRepeater>> } | undefined;

  function nodes(generation: number) {
    if (directory?.generation === generation && directory.until > Date.now()) return directory.nodes;
    const pending = query<HopReachRepeater>(`SELECT lower(n.node_id) AS public_key, n.name, n.lat, n.lon,
        n.last_seen AS last_heard, n.created_at AS first_seen, n.advert_count
      FROM core.node_identity_nodes n
      WHERE ${eligible}
      ORDER BY n.node_id LIMIT $1`, [DIRECTORY_LIMIT + 1], AbortSignal.timeout(5000))
      .then(({ rows }) => {
        if (rows.length > DIRECTORY_LIMIT) throw new Error('HOPREACH_DIRECTORY_LIMIT');
        return new Map(rows.map(row => [row.public_key, row]));
      })
      .catch((error: unknown) => {
        if (directory?.nodes === pending) directory = undefined;
        throw error;
      });
    directory = { generation, until: Date.now() + 15_000, nodes: pending };
    return pending;
  }

  async function scopes(generation: number) {
    const { rows } = await query<{ region: string; node_id: string }>(`
      SELECT m.region, lower(m.node_id) AS node_id FROM core.region_scope_members m
      JOIN core.region_scope_run r ON r.network = $1 AND r.visibility_generation = $2
      ORDER BY m.region, m.node_id LIMIT 10001`, [network, generation], AbortSignal.timeout(3000));
    if (rows.length > 10_000) return new Map<string, string[]>();
    const publicNodes = await nodes(generation);
    const eligibleScopes = new Map<string, string[]>();
    for (const row of rows) {
      if (!publicNodes.has(row.node_id) || !/^#?[a-z0-9_-]{1,24}$/i.test(row.region)) continue;
      const scope = row.region.startsWith('#') ? row.region : '#' + row.region;
      const list = eligibleScopes.get(row.node_id) ?? [];
      list.push(scope);
      eligibleScopes.set(row.node_id, list);
    }
    return eligibleScopes;
  }

  async function repeaters(generation: number) {
    const [directory, membership] = await Promise.all([nodes(generation), scopes(generation)]);
    return {
      type: 'FeatureCollection' as const,
      visibility_generation: generation,
      features: Array.from(directory.values(), node => {
        const age = node.last_heard ? Date.now() - new Date(node.last_heard).getTime() : Infinity;
        return {
          type: 'Feature',
          geometry: { type: 'Point', coordinates: [node.lon, node.lat] },
          properties: { ...node, status: age < 86_400_000 ? 'active' : age < 7 * 86_400_000 ? 'degraded' : 'silent',
            observed_scopes: membership.get(node.public_key) ?? [] },
        };
      }),
    };
  }

  async function reach(key: string, days: number, generation: number) {
    const directory = await nodes(generation);
    const repeater = directory.get(key);
    if (!repeater) return null;
    const { rows } = await query<{ pubkey: string; we_hear: number; they_hear: number; bidir: boolean }>(`
      SELECT lower(CASE WHEN l.node_a_id = $1 THEN l.node_b_id ELSE l.node_a_id END) AS pubkey,
             CASE WHEN l.node_a_id = $1 THEN l.count_b_to_a ELSE l.count_a_to_b END::integer AS we_hear,
             CASE WHEN l.node_a_id = $1 THEN l.count_a_to_b ELSE l.count_b_to_a END::integer AS they_hear,
             l.count_a_to_b > 0 AND l.count_b_to_a > 0 AS bidir
      FROM core.node_identity_links l
      WHERE (l.node_a_id = $1 OR l.node_b_id = $1) AND l.observed_count > 0
        AND l.last_observed >= NOW() - ($2::integer * INTERVAL '1 day')
      ORDER BY l.observed_count DESC, l.node_a_id, l.node_b_id LIMIT 250`, [key.toUpperCase(), days], AbortSignal.timeout(3000));
    return { links: rows.flatMap(row => {
      const peer = directory.get(row.pubkey);
      if (!peer) return [];
      const radians = Math.PI / 180;
      const a = Math.sin((peer.lat - repeater.lat) * radians / 2) ** 2
        + Math.cos(repeater.lat * radians) * Math.cos(peer.lat * radians)
        * Math.sin((peer.lon - repeater.lon) * radians / 2) ** 2;
      return [{ ...row, name: peer.name, lat: peer.lat, lon: peer.lon,
        distance_km: 12_742 * Math.asin(Math.sqrt(Math.min(1, a))) }];
    }) };
  }

  async function graph(generation: number) {
    const publicNodes = await nodes(generation);
    const keys = Array.from(publicNodes.keys(), key => key.toUpperCase());
    const limit = 20_000;
    const { rows } = await query<{ a: string; b: string; a_to_b: number; b_to_a: number }>(`
      SELECT lower(node_a_id) AS a, lower(node_b_id) AS b,
             count_a_to_b::integer AS a_to_b, count_b_to_a::integer AS b_to_a
      FROM core.node_identity_links
      WHERE node_a_id = ANY($1) AND node_b_id = ANY($1)
        AND observed_count > 0 AND last_observed >= NOW() - INTERVAL '7 days'
      ORDER BY observed_count DESC, node_a_id, node_b_id LIMIT $2`, [keys, limit + 1], AbortSignal.timeout(5000));
    return { links: rows.slice(0, limit), truncated: rows.length > limit };
  }

  async function replay(hash: string, seconds: number, generation: number, detail = false) {
    const scope = buildScopePlaceholders(2, network);
    const filter = buildPacketScopeClause(scope, 'p', network) + buildPublicPacketPrivacyClause('p');
    const { rows: targets } = await query<{ target: Date | null }>(`
      SELECT min(p.time) AS target FROM mesh.packets p
      WHERE p.packet_hash = $1 AND p.time >= NOW() - INTERVAL '30 days' ${filter}`,
    [hash, ...scope.params], AbortSignal.timeout(4000));
    const time = targets[0]?.target;
    if (!time) return null;
    const timestamp = new Date(time).getTime();
    const halfWindow = seconds * 1000;
    const readWindow = (half: number, limit: number, onlyTarget: boolean) => {
      const windowScope = buildScopePlaceholders(5, network);
      return query<PacketRow>(`WITH observations AS MATERIALIZED (
        SELECT p.time, p.packet_hash, p.network, p.src_node_id, p.rx_node_id, p.route_type, p.region_scope,
               octet_length(p.raw_hex) / 2 AS frame_bytes, p.path_hash_size_bytes AS hash_size,
               cardinality(p.path_hashes) AS hop_count, p.rssi, p.snr
        FROM mesh.packets p
        WHERE p.time BETWEEN $1 AND $2 AND ($3::text IS NULL OR p.packet_hash = $3)
          ${buildPacketScopeClause(windowScope, 'p', network)} ${buildPublicPacketPrivacyClause('p')}
        ORDER BY p.time, p.packet_hash, p.rx_node_id LIMIT $4
      ) SELECT o.time AS timestamp, o.packet_hash AS hash, o.route_type, o.region_scope, o.frame_bytes,
          o.hash_size, o.hop_count, o.rssi, o.snr,
          COALESCE(s.canonical_node_id, o.src_node_id) AS sender,
          COALESCE(r.canonical_node_id, o.rx_node_id) AS observer, evidence.canonical_path
        FROM observations o
        LEFT JOIN core.node_identity_aliases s ON s.source_node_id = o.src_node_id
        LEFT JOIN core.node_identity_aliases r ON r.source_node_id = o.rx_node_id
        LEFT JOIN analytics.path_slow_resolutions evidence ON evidence.packet_hash = o.packet_hash AND evidence.network = o.network
        ORDER BY o.time, o.packet_hash, o.rx_node_id`,
      [new Date(timestamp - half), new Date(timestamp + half), onlyTarget ? hash : null, limit + 1, ...windowScope.params],
      AbortSignal.timeout(6000));
    };
    if (detail) {
      const [receptions, directory] = await Promise.all([readWindow(halfWindow, MAX_RECEPTION_ROWS, true), nodes(generation)]);
      const observations = receptions.rows.slice(0, MAX_RECEPTION_ROWS).map(row => replayPacketMetadata(row, directory));
      return observations.length ? { packet: observations[0], observations, hitCap: receptions.rows.length > MAX_RECEPTION_ROWS } : null;
    }
    const [primary, contextual, receptions, directory] = await Promise.all([
      readWindow(halfWindow, PACKET_LIMIT, false),
      readWindow(LIVENESS_MS, PACKET_LIMIT, false),
      readWindow(halfWindow, MAX_RECEPTION_ROWS, true),
      nodes(generation),
    ]);
    const metadata = (rows: PacketRow[], limit: number) => rows.slice(0, limit).map(row => replayPacketMetadata(row, directory));
    const observations = metadata(receptions.rows, MAX_RECEPTION_ROWS);
    if (!observations.length) return null;
    return {
      packet: observations[0],
      observations,
      packets: metadata(primary.rows, PACKET_LIMIT),
      liveness: metadata(contextual.rows, PACKET_LIMIT),
      hitCap: primary.rows.length > PACKET_LIMIT || contextual.rows.length > PACKET_LIMIT
        || receptions.rows.length > MAX_RECEPTION_ROWS,
      visibility_generation: generation,
    };
  }

  return { nodes, repeaters, scopes, reach, graph, replay };
}
