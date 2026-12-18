import { boundary, crownDependencies, unitedKingdom } from '../contracts/ukBoundary.generated.js';
import { countryRings } from './internationalAreas.generated.js';

// At 1:10m the generalised coastline can be a little inland of a harbour.
// Allow 250 m on shorelines only (Galway's audit point is 127 m outside).
// Use the actual position, never the public map's rounded density cell.
const coastMetres = 250;
const metresPerDegree = 111_195;

const areas = Object.entries(countryRings).map(([country, rings]) => {
  const shape = boundary(rings.map(([points]) => points));
  const polygons = shape.polygons.map((polygon, i) => {
    // Runs mark edges shared with other countries, including non-eligible
    // neighbours. A land border must never receive the coastline allowance.
    const inland = new Uint8Array(polygon.ring.length / 2);
    const runs = rings[i][1].split(' ').map(Number);
    for (let j = 1; j < runs.length; j += 2) inland.fill(1, runs[j - 1], runs[j]);
    return { ...polygon, inland };
  });
  const south = Math.min(...polygons.map(p => p.south)) - coastMetres / metresPerDegree;
  const north = Math.max(...polygons.map(p => p.north)) + coastMetres / metresPerDegree;
  const width = coastMetres / (metresPerDegree * Math.cos(north * Math.PI / 180));
  const west = Math.min(...polygons.map(p => p.west)) - width;
  const east = Math.max(...polygons.map(p => p.east)) + width;
  return { country, south, north, west, east, polygons, contains: shape.contains };
});

// Coarse SQL prefilter only. Keep most UK sites out of the candidate list,
// including southern England which overlaps the French bounding box. Tests
// check that all monitored polygons fit with room for the coastal allowance.
export const candidateEnvelopes = [
  [51, 56, -11, -5.9],   // Ireland
  [49.8, 72, 0, 35],     // Northern mainland and islands
  [35, 49.85, -11, 35],  // Southern mainland and islands
  [70, 72, -10, -7],     // Jan Mayen
] as const;

export const internationalAreaSql = candidateEnvelopes.map(([south, north, west, east]) =>
  `(lat BETWEEN ${south} AND ${north} AND lon BETWEEN ${west} AND ${east})`).join(' OR ');

function nearCoast(area: typeof areas[number], lat: number, lon: number) {
  const scaleX = metresPerDegree * Math.cos(lat * Math.PI / 180);
  const dy = coastMetres / metresPerDegree, dx = coastMetres / scaleX;
  for (const { ring, bands, inland, south, north, west, east } of area.polygons) {
    if (lat < south - dy || lat > north + dy || lon < west - dx || lon > east + dx) continue;
    for (let band = Math.floor((lat - dy) * 10); band <= Math.floor((lat + dy) * 10); band++) {
      for (const i of bands.get(band) ?? []) {
        if (inland[i / 2]) continue;
        const j = (i + 2) % ring.length;
        // Project the point onto this short segment in local metres.
        const x = (lon - ring[i]) * scaleX, y = (lat - ring[i + 1]) * metresPerDegree;
        const vx = (ring[j] - ring[i]) * scaleX, vy = (ring[j + 1] - ring[i + 1]) * metresPerDegree;
        const t = Math.max(0, Math.min(1, (x * vx + y * vy) / (vx * vx + vy * vy || 1)));
        if ((x - t * vx) ** 2 + (y - t * vy) ** 2 <= coastMetres ** 2) return true;
      }
    }
  }
  return false;
}

export function countryFromLatLon(lat: number, lon: number): string | null {
  if (!Number.isFinite(lat) || !Number.isFinite(lon) || unitedKingdom.contains(lat, lon)
    || crownDependencies.contains(lat, lon)) return null;
  const possible = areas.filter(a => lat >= a.south && lat <= a.north && lon >= a.west && lon <= a.east);
  // Land wins over all nearby coastlines, including across the Irish border.
  return possible.find(a => a.contains(lat, lon))?.country
    ?? possible.find(a => nearCoast(a, lat, lon))?.country ?? null;
}

type Candidate = [lat: number, lon: number, lastSeen: string, adverts: number | null, active: boolean];

export function internationalSummary(candidates: Candidate[]) {
  let latest: Candidate | undefined;
  let activeCount = 0, totalAdverts = 0;
  for (const candidate of candidates) {
    const [lat, lon, , adverts, active] = candidate;
    if (!countryFromLatLon(lat, lon)) continue;
    // The scoped query sorts by recency, with deterministic ties.
    latest ??= candidate;
    if (active) activeCount++;
    totalAdverts += adverts ?? 0;
  }
  return {
    count_connected: String(activeCount),
    total_adverts: latest ? String(totalAdverts) : null,
    last_seen_at: latest?.[2] ?? null,
    last_lat: latest?.[0] ?? null,
    last_lon: latest?.[1] ?? null,
  };
}
