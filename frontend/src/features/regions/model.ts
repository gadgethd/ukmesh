// Region-scope model helpers for the public /regions page.
//
// Pure functions only — the map overlay builders and page components consume
// these; tests run them under node without a DOM.

export type RegionConfidence = 'confirmed' | 'probable' | 'single';

export type RegionMember = {
  nodeId: string;
  name: string | null;
  role: number | null;
  lat: number | null;
  lon: number | null;
  packets: number;
  /** True for universal bridge repeaters that relay most of the network's regions. */
  isBridge?: boolean;
};

export type RegionSummary = {
  name: string;
  packetsTotal: number;
  memberCount: number;
  repeaterMemberCount: number;
  confidence: RegionConfidence;
  firstSeen: string | null;
  lastSeen: string | null;
  members: RegionMember[];
};

export type RegionRepeater = {
  nodeId: string;
  name: string | null;
  role: number | null;
  lat: number | null;
  lon: number | null;
  status: 'green' | 'red';
  evidence: string;
  scopedPackets: number;
  unscopedPackets7d: number;
  regions: Record<string, number>;
};

export type RegionSummaryPayload = {
  generatedAt: string | null;
  windowDays: number | null;
  regions: RegionSummary[];
};

export type RegionRepeatersPayload = {
  generatedAt: string | null;
  repeaters: RegionRepeater[];
};

export type UnattributedClusterNode = {
  nodeId: string;
  name: string | null;
  lat: number;
  lon: number;
  packets: number;
};

/**
 * A footprint of scoped packets that no public region name explains. It has no
 * `name` on purpose: private regions derive their key from stored material, so
 * the name is not recoverable from traffic. The map shows where the traffic is
 * heard, not a guessed label.
 */
export type UnattributedCluster = {
  id: string;
  lat: number;
  lon: number;
  packets: number;
  nodeCount: number;
  firstSeen: string | null;
  lastSeen: string | null;
  topNodes: UnattributedClusterNode[];
};

export type UnattributedPayload = {
  generatedAt: string | null;
  windowDays: number | null;
  clusters: UnattributedCluster[];
  totals: { clusters: number; packets: number; nodes: number };
};

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function count(value: unknown): boolean {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function nullableText(value: unknown): boolean {
  return value === null || typeof value === 'string';
}

function isNode(value: unknown): value is Record<string, unknown> {
  return record(value) && typeof value.nodeId === 'string' && nullableText(value.name)
    && (value.lat === null || Number.isFinite(value.lat)) && (value.lon === null || Number.isFinite(value.lon));
}

export function isRegionSummaryPayload(value: unknown): value is RegionSummaryPayload {
  return record(value) && Array.isArray(value.regions) && nullableText(value.generatedAt)
    && (value.windowDays === null || count(value.windowDays))
    && value.regions.every(region => record(region) && typeof region.name === 'string'
      && count(region.memberCount) && count(region.packetsTotal) && count(region.repeaterMemberCount)
      && ['single', 'probable', 'confirmed'].some(level => level === region.confidence)
      && nullableText(region.firstSeen) && nullableText(region.lastSeen)
      && Array.isArray(region.members) && region.members.every(member => isNode(member)
        && (member.role === null || count(member.role)) && count(member.packets)
        && (member.isBridge === undefined || typeof member.isBridge === 'boolean')));
}

export function isRegionRepeatersPayload(value: unknown): value is RegionRepeatersPayload {
  return record(value) && nullableText(value.generatedAt) && Array.isArray(value.repeaters)
    && value.repeaters.every(repeater => isNode(repeater) && (repeater.role === null || count(repeater.role))
      && (repeater.status === 'green' || repeater.status === 'red') && typeof repeater.evidence === 'string'
      && count(repeater.scopedPackets) && count(repeater.unscopedPackets7d)
      && record(repeater.regions) && Object.values(repeater.regions).every(count));
}

export function isUnattributedPayload(value: unknown): value is UnattributedPayload {
  return record(value) && nullableText(value.generatedAt) && (value.windowDays === null || count(value.windowDays))
    && record(value.totals) && count(value.totals.clusters) && count(value.totals.nodes) && count(value.totals.packets)
    && Array.isArray(value.clusters) && value.clusters.every(cluster => record(cluster)
      && typeof cluster.id === 'string' && Number.isFinite(cluster.lat) && Number.isFinite(cluster.lon)
      && count(cluster.packets) && count(cluster.nodeCount) && nullableText(cluster.firstSeen) && nullableText(cluster.lastSeen)
      && Array.isArray(cluster.topNodes) && cluster.topNodes.every(node => isNode(node)
        && Number.isFinite(node.lat) && Number.isFinite(node.lon) && count(node.packets)));
}

const REGION_PALETTE = [
  '#22d3ee', '#a78bfa', '#34d399', '#fbbf24', '#f472b6', '#60a5fa',
  '#f87171', '#4ade80', '#facc15', '#c084fc', '#38bdf8', '#fb923c',
] as const;

/** Stable per-region colour: same name always maps to the same palette entry. */
export function regionColor(name: string): string {
  let hash = 0;
  for (let index = 0; index < name.length; index += 1) {
    hash = (hash * 31 + name.charCodeAt(index)) >>> 0;
  }
  return REGION_PALETTE[hash % REGION_PALETTE.length]!;
}

/** Mirrors the backend evidence tiers (>=4 confirmed, 2-3 probable, 1 single). */
export function confidenceFor(packets: number): RegionConfidence {
  if (packets >= 4) return 'confirmed';
  if (packets >= 2) return 'probable';
  return 'single';
}

/**
 * Display threshold for the default map and list: regions with fewer than
 * three decoded packets are chance-match grade — the 2026-10 calibration
 * measured ~15% of candidate names picking up a single spurious hit over the
 * whole corpus, so 1-2 observations stay hidden unless the user opts in.
 */
export const REGION_ESTABLISHED_MIN_PACKETS = 3;

export function isEstablished(region: Pick<RegionSummary, 'packetsTotal'>): boolean {
  return region.packetsTotal >= REGION_ESTABLISHED_MIN_PACKETS;
}

/** Regions for the default view; low-confidence ones appear only when asked for. */
export function regionsForDisplay(
  regions: readonly RegionSummary[],
  includeLowConfidence: boolean,
): RegionSummary[] {
  return includeLowConfidence ? [...regions] : regions.filter(isEstablished);
}

export function compactNumber(value: number): string {
  return new Intl.NumberFormat('en-GB', { notation: 'compact', maximumFractionDigits: 1 }).format(value);
}

export type Coordinate = [number, number];

export function hasCoordinates<T extends { lat: number | null; lon: number | null }>(member: T): member is T & { lat: number; lon: number } {
  const { lat, lon } = member;
  return lat != null && lon != null
    && Number.isFinite(lat) && Number.isFinite(lon)
    && lat >= -90 && lat <= 90
    && lon >= -180 && lon <= 180
    && !(Math.abs(lat) < 1e-6 && Math.abs(lon) < 1e-6);
}

/**
 * Andrew's monotone chain over [lon, lat] points. Returns the hull vertices
 * counter-clockwise without repeating the first point; collinear inputs yield
 * fewer than three vertices (callers treat that as "no polygon").
 */
export function convexHull(points: ReadonlyArray<Coordinate>): Coordinate[] {
  const unique = [...new Map(points.map(([x, y]) => [`${x},${y}`, [x, y] as Coordinate])).values()]
    .sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  if (unique.length <= 2) return unique;
  const cross = (o: Coordinate, a: Coordinate, b: Coordinate): number =>
    (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0]);
  function half(sorted: Coordinate[]): Coordinate[] {
    const result: Coordinate[] = [];
    for (const point of sorted) {
      while (result.length >= 2 && cross(result[result.length - 2]!, result[result.length - 1]!, point) <= 0) result.pop();
      result.push(point);
    }
    result.pop();
    return result;
  }
  return half(unique).concat(half(unique.reverse()));
}

// UK Mesh's approximate North East service area. Follow the east coast north
// from just above York, the English side of the border, then the Pennines.
// This is a geographic guide, independent of which relays heard a packet.
const northEast: Coordinate[] = [
  [-2.12, 54.04], [-0.18, 54.04], [-0.09, 54.12], [-0.23, 54.19],
  [-0.37, 54.28], [-0.67, 54.5], [-1.15, 54.65], [-1.3, 54.78],
  [-1.37, 55], [-1.57, 55.34], [-1.61, 55.5], [-1.8, 55.64],
  [-2.02, 55.77], [-2.2, 55.66], [-2.18, 55.55], [-2.34, 55.46],
  [-2.5, 55.33], [-2.65, 55.2], [-2.55, 54.95], [-2.4, 54.66],
  [-2.27, 54.42], [-2.12, 54.04],
];

export function hasGeographicArea(region: RegionSummary): boolean {
  return region.name.toLowerCase() === 'eng-ne';
}

// Estimate one local core. Never join distant groups through a chain of relays.
// The support radius grows slowly with evidence and stops at 75 km.
export function regionRing(region: RegionSummary): Coordinate[] | null {
  if (hasGeographicArea(region)) return northEast;
  if (region.packetsTotal < 10) return null;
  const located = region.members.filter(hasCoordinates).filter(m => !m.isBridge && m.packets >= 3);
  const repeaters = located.filter(m => m.role === 2);
  const points = repeaters.length >= 3 ? repeaters : located;
  if (points.length < 3) return null;
  const radius = Math.min(75, 15 + 3 * Math.sqrt(region.packetsTotal));
  let best = 0;
  let hull: Coordinate[] = [];
  for (const centre of points) {
    const scale = Math.cos(centre.lat * Math.PI / 180);
    const cluster: Coordinate[] = [];
    let score = 0;
    for (const m of points) {
      const km = 111.32 * Math.hypot(m.lat - centre.lat, (m.lon - centre.lon) * scale);
      if (km > radius) continue;
      cluster.push([m.lon, m.lat]);
      // Cap one busy station's influence and favour tightly grouped neighbours.
      score += (1 + Math.min(1, m.packets / region.packetsTotal)) * (1 - 0.5 * km / radius);
    }
    if (score <= best || cluster.length < 3) continue;
    const candidate = convexHull(cluster);
    if (candidate.length < 3) continue;
    hull = candidate;
    best = score;
  }
  if (hull.length < 3) return null;
  const ring = hull.map(([lon, lat]) => [Number(lon.toFixed(5)), Number(lat.toFixed(5))] as Coordinate);
  return [...ring, ring[0]!];
}

/** Node ids of a region's resolved relay members, for map filtering. */
export function memberIdSet(region: RegionSummary): Set<string> {
  return new Set(region.members.map((member) => member.nodeId));
}

/**
 * Footprint radius for an unattributed cluster: a 10 km floor so a cluster is
 * visible at country zoom, growing with the square root of its packet count and
 * capped well below the clustering radius (60 km) so neighbouring clusters stay
 * distinguishable.
 */
export function unattributedRadiusKm(packets: number): number {
  return Math.min(48, 10 + Math.sqrt(Math.max(0, packets)) * 1.1);
}

/** Closed GeoJSON ring (lon/lat) approximating a cluster footprint. */
export function unattributedRing(cluster: UnattributedCluster, segments = 48): Coordinate[] {
  const radiusKm = unattributedRadiusKm(cluster.packets);
  const dLat = radiusKm / 111.32;
  const dLon = radiusKm / (111.32 * Math.max(0.2, Math.cos((cluster.lat * Math.PI) / 180)));
  const ring: Coordinate[] = [];
  for (let index = 0; index < segments; index += 1) {
    const angle = (index / segments) * Math.PI * 2;
    ring.push([
      Number((cluster.lon + Math.cos(angle) * dLon).toFixed(5)),
      Number((cluster.lat + Math.sin(angle) * dLat).toFixed(5)),
    ]);
  }
  ring.push(ring[0]!);
  return ring;
}

export function formatGeneratedAt(value: string | null): string | null {
  if (!value) return null;
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return null;
  return date.toLocaleString('en-GB', {
    day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit',
  });
}
