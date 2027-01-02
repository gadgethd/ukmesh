import { MAX_HOP_KM } from '../path-shared/scoring.js';
import { haversineKm } from '../platform/geo.js';
import { expandResolverScope } from '../networks.js';
import { publicPacketPrivacySql } from '../platform/query/networkFilters.js';
import { buildNodePathHashIndex, getNodesForPathHash, normalizePathHash } from '../path-hash/utils.js';
import type { OriginEstimate } from './types.js';
import type { SpamMessageConfig } from './config.js';
import { nearestRegion, levelFor } from './origin.js';

type QueryFn = <T extends Record<string, unknown> = Record<string, unknown>>(
  text: string,
  params?: unknown[],
) => Promise<{ rows: T[] }>;

type Point = { lat: number; lon: number };
type Relay = Point & { node_id: string };
type Reception = {
  packet_hash: string;
  rx_node_id: string;
  hop_count: number;
  path_hashes: string[];
  olat: number;
  olon: number;
};
type Link = { node_a_id: string; node_b_id: string; corroborated: boolean };
type Vote = { relay: Relay; rx: string; pair: string; weight: number; corroborated: boolean };

function distance(a: Point, b: Point) {
  return haversineKm(a.lat, a.lon, b.lat, b.lon);
}

function edge(a: string, b: string) {
  return a < b ? a + ':' + b : b + ':' + a;
}

// The winning row depends only on the hash and network. Read the union of
// candidates once per network per analysis, then isolate each incident's
// votes in memory. Nothing survives a visibility generation or run change.
export async function loadSpamReceptions(
  packetHashes: string[],
  network: string | null,
  query: QueryFn,
): Promise<ReadonlyMap<string, Reception>> {
  const ids = [...new Set(packetHashes)].filter(Boolean);
  if (!ids.length) return new Map();
  const scope = network == null ? null : expandResolverScope(network);
  const receptions = await query<Reception>(
    `SELECT DISTINCT ON (p.packet_hash) p.packet_hash, p.rx_node_id,
            p.hop_count, p.path_hashes, n.lat AS olat, n.lon AS olon
       FROM (
         -- Filter the binary keys before testing the length of every
         -- compressed route, even on heavily repeated transmissions.
         SELECT p.packet_hash, p.rx_node_id, p.time, p.hop_count, p.path_hashes
         FROM mesh.packets_by_hash($1::text[]) p
         WHERE p.packet_type = 5
           AND ($2::text[] IS NULL OR p.network = ANY($2))
           AND p.hop_count > 0
           AND ${publicPacketPrivacySql('p')}
         OFFSET 0
       ) p
       JOIN core.nodes n ON n.node_id = p.rx_node_id
      WHERE cardinality(p.path_hashes) > 0
        AND n.lat BETWEEN -90 AND 90 AND n.lon BETWEEN -180 AND 180
        AND NOT (n.lat = 0 AND n.lon = 0)
        AND (n.name IS NULL OR n.name NOT LIKE '%🚫%')
      ORDER BY p.packet_hash, p.hop_count, p.time, p.rx_node_id, p.path_hashes`,
    [ids, scope],
  );
  return new Map(receptions.rows.map(r => [r.packet_hash, r]));
}

/** One vote per transmission. For long routes use the source end of the
 * path, independently corroborated by longer radio IDs. Walking backwards
 * from a distant receiver through ambiguous short IDs biases the result
 * towards the receiver's own neighbourhood. */
export async function resolveSpamOrigin(
  packetHashes: string[],
  network: string | null,
  query: QueryFn,
  cfg: SpamMessageConfig,
  prefetched?: ReadonlyMap<string, Reception>,
): Promise<OriginEstimate | null> {
  const ids = [...new Set(packetHashes)].filter(Boolean);
  if (!ids.length) return null;
  const scope = network == null ? null : expandResolverScope(network);
  const receptions = prefetched ?? await loadSpamReceptions(ids, network, query);
  const unique = prefetched
    ? ids.flatMap(id => { const match = receptions.get(id); return match ? [match] : []; })
    : [...receptions.values()];
  // The SQL has already selected the shortest route per packet. Sort by
  // hash for a reproducible sample independent of storage or arrival order.
  const rows = unique.sort((a,b) => a.packet_hash.localeCompare(b.packet_hash));
  if (rows.length < cfg.originPathMinVotes) return null;
  const minHop = Math.min(...rows.map(r => Number(r.hop_count)));
  const distant = minHop > cfg.originNearHopMax;
  const sample = (distant ? rows : rows.filter(r => r.hop_count <= minHop + cfg.originNearHopSlack)
    .sort((a,b) => a.hop_count - b.hop_count)).slice(0, cfg.originPathMaxPackets);
  if (sample.length < cfg.originPathMinVotes) return null;

  const nodes = await query<Relay>(
    `SELECT node_id, lat, lon FROM core.public_path_nodes
      WHERE ($1::text[] IS NULL OR network = ANY($1)) AND role = 2
        AND lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180
        AND NOT (abs(lat) < 5 AND abs(lon) < 5)
        AND (name IS NULL OR name NOT LIKE '%🚫%')`,
    [scope],
  );
  const index = buildNodePathHashIndex(nodes.rows);
  const candidates = (hash: string) => getNodesForPathHash(index, normalizePathHash(hash));
  const universe = new Set<string>();
  for (const r of sample) {
    if (!distant) universe.add(r.rx_node_id);
    for (const hash of distant ? r.path_hashes.slice(0, 2) : r.path_hashes) {
      for (const node of candidates(hash)) universe.add(node.node_id);
    }
  }
  if (!universe.size) return null;
  // Terrain predictions and forced links are not observed traffic. The
  // timestamp describes the last observation of the edge at any ID width.
  const links = await query<Link>(
    `SELECT node_a_id, node_b_id,
            (multibyte_observed_count >= 2 AND last_observed >= NOW() - INTERVAL '30 days') AS corroborated
       FROM core.node_links
      WHERE node_a_id = ANY($1) AND node_b_id = ANY($1)
        AND (observed_count > 0 OR multibyte_observed_count > 0)`,
    [[...universe]],
  );
  const observed = new Map(links.rows.map(l => [edge(l.node_a_id, l.node_b_id), l.corroborated]));
  const votes: Vote[] = [];
  for (const r of sample) {
    const pair = r.path_hashes.slice(0, 2).map(normalizePathHash).join('/');
    const rx = r.rx_node_id;
    if (distant) {
      if (r.path_hashes.length < 2) continue;
      const second = candidates(r.path_hashes[1]!);
      const possible = candidates(r.path_hashes[0]!).filter(a => second.some(b =>
        a.node_id !== b.node_id && observed.get(edge(a.node_id, b.node_id))
        && distance(a,b) <= MAX_HOP_KM));
      // Competing first repeaters with the same short IDs cannot be
      // distinguished by choosing the one closest to a distant observer.
      if (possible.length === 1) votes.push({ relay: possible[0]!, rx, pair, weight: 1, corroborated: true });
      continue;
    }

    let previous: Relay = { node_id: rx, lat: Number(r.olat), lon: Number(r.olon) };
    let linked = 0;
    let resolved = true;
    for (const hash of [...r.path_hashes].reverse()) {
      const nearby = candidates(hash).filter(n => n.node_id !== previous.node_id && distance(previous,n) <= MAX_HOP_KM);
      const known = nearby.filter(n => observed.has(edge(previous.node_id,n.node_id)));
      const pool = known.length ? known : nearby;
      if (!pool.length) { resolved = false; break; }
      if (known.length) linked++;
      previous = pool.sort((a,b) => distance(previous,a) - distance(previous,b)
        || a.node_id.localeCompare(b.node_id))[0]!;
    }
    if (resolved) {
      const corroborated = linked >= r.path_hashes.length / 2;
      const weight = (corroborated ? 1 : cfg.originPathAmbiguousWeight) / (1 + Number(r.hop_count));
      votes.push({ relay: previous, rx, pair, weight, corroborated });
    }
  }
  if (votes.length < cfg.originPathMinVotes) return null;

  // A frequently repeated route is one piece of geographic evidence.
  // Limit its leverage and find the best-supported area, not the single
  // most frequent node. Decline to choose between incompatible areas.
  if (distant) {
    const counts = new Map<string, number>();
    for (const v of votes) counts.set(v.pair, (counts.get(v.pair) ?? 0) + 1);
    for (const v of votes) v.weight /= counts.get(v.pair)!;
  }
  const weight = (vs: Vote[]) => vs.reduce((sum,v) => sum + v.weight, 0);
  const clusters = votes.map(anchor => votes.filter(v => distance(anchor.relay,v.relay) <= cfg.originPathClusterKm));
  const best = clusters.sort((a,b) => weight(b) - weight(a))[0]!;
  const total = weight(best);
  const observers = new Set(best.map(v => v.rx)).size;
  const pairs = new Set(best.map(v => v.pair)).size;
  const dominance = total / weight(votes);
  if (total <= 0 || best.length < cfg.originPathMinVotes || observers < cfg.originMinObservers
    || dominance < 0.6 || (distant && (pairs < 2 || best.length * 3 < sample.length))) return null;

  const lat = best.reduce((sum,v) => sum + v.relay.lat * v.weight, 0) / total;
  const lon = best.reduce((sum,v) => sum + v.relay.lon * v.weight, 0) / total;
  const spread = Math.max(...best.map(v => distance({lat,lon}, v.relay)));
  const coverage = best.length / sample.length;
  const linkedShare = best.filter(v => v.corroborated).length / best.length;
  // Even an unambiguous relay is not the transmitter. No high-confidence
  // origin from a distant network or purely geographic matching.
  const confidence = Math.min(distant ? 0.6 : linkedShare < 0.5 ? 0.5 : 0.85,
    dominance * (0.25 + 0.35 * coverage + 0.25 * linkedShare));
  const radiusKm = 5 * Math.ceil(Math.max(cfg.originMinRadiusKm,
    spread + cfg.originPerHopKm * (distant || linkedShare < 0.5 ? 2 : 1)) / 5);
  const reasons = [
    `${best.length} of ${sample.length} sampled transmissions support this area across ${observers} receivers`,
    distant
      ? `${pairs} first relay pairs match links observed with longer identifiers. Nearest reception was ${minHop} hops away`
      : `Short paths traced from receivers using observed links and distance (nearest ${minHop} hops)`,
    'The estimate describes the relay area. The sender may be outside it.',
  ];
  return { lat, lon, radiusKm, region: nearestRegion(lat, lon, cfg.regionSnapKm),
    confidence, level: levelFor(confidence, observers, cfg), observerCount: observers, reasons };
}
