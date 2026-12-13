import grid from './land.json' with { type: 'json' };
import type { RegionSummaryDto } from '../api/routes/regions.js';

type Point = [number, number];
type Ring = Point[];
export type Footprint = Ring[][];
type Site = { lat: number; lon: number; weight: number };
const { dx, dy, west, south, rows } = grid;
const width = 320;
const size = width * rows.length;
const land = new Uint8Array(size);
for (const [i, mask] of [rows, grid.ireland].entries()) {
  for (const [y, spans] of mask.entries()) {
    for (let j = 0; j < spans.length; j += 2) land.fill(i + 1, y * width + spans[j], y * width + spans[j + 1]);
  }
}

// Collapse co-located keys. A bridge is still evidence, but a relay dedicated
// to a scope is more informative than a site repeating dozens of scopes.
function sitesFor(region: RegionSummaryDto, traffic: Map<string, number>): Site[] {
  const sites = new Map<number, Site>();
  for (const { nodeId, role, lat, lon, packets, isBridge } of region.members) {
    if (role !== 2 || lat === null || lon === null || !Number.isFinite(lat) || !Number.isFinite(lon) || packets < 3) continue;
    const x = Math.floor((lon - west) / dx), y = Math.floor((lat - south) / dy);
    if (x < 0 || x >= width || y < 0 || y >= rows.length) continue;
    const key = y * width + x;
    // A small number of forwarded packets on a busy bridge gives little
    // evidence of local activity. Taper its influence below a 1% share.
    const share = packets / (traffic.get(nodeId) || packets);
    const bridgeWeight = isBridge ? 0.65 * Math.min(1, share * 100) : 1;
    const weight = Math.sqrt(Math.min(1, packets / region.packetsTotal)) * bridgeWeight;
    if (weight < 0.05) continue;
    const prior = sites.get(key);
    if (!prior || weight > prior.weight) sites.set(key, { lat, lon, weight });
  }
  // A pair of nearby radios can straddle a grid boundary. Keep the
  // strongest observation so a single site cannot corroborate itself.
  const distinct: Site[] = [];
  for (const site of [...sites.values()].sort((a, b) => b.weight - a.weight || a.lat - b.lat || a.lon - b.lon)) {
    const kmPerDegree = 111.32 * Math.cos(site.lat * Math.PI / 180);
    if (!distinct.some(other => Math.hypot((other.lon - site.lon) * kmPerDegree, (other.lat - site.lat) * 111.32) < 2.5)) {
      distinct.push(site);
    }
  }
  return distinct;
}

// Each cell needs nearby corroboration. The three strongest contributions
// bound the influence of dense cities and avoid rewarding duplicate receivers.
function scoreSites(sites: Site[], radius: number, peak: Float32Array) {
  const best = new Float32Array(size), second = new Float32Array(size), third = new Float32Array(size);
  const touched: number[] = [];
  for (const site of sites) {
    const cx = (site.lon - west) / dx - 0.5, cy = (site.lat - south) / dy - 0.5;
    const island = land[Math.round(cy) * width + Math.round(cx)];
    const rx = radius / (111.32 * dx * Math.cos(site.lat * Math.PI / 180));
    const ry = radius / (111.32 * dy);
    for (let y = Math.max(0, Math.ceil(cy - ry)); y <= Math.min(rows.length - 1, cy + ry); y++) {
      const vertical = ((y - cy) / ry) ** 2;
      for (let x = Math.max(0, Math.ceil(cx - rx)); x <= Math.min(width - 1, cx + rx); x++) {
        const key = y * width + x;
        if (!land[key] || (island && island !== land[key])) continue;
        const d2 = vertical + ((x - cx) / rx) ** 2;
        if (d2 >= 1) continue;
        let contribution = site.weight * (1 - d2);
        if (!best[key]) touched.push(key);
        if (contribution > best[key]) [best[key], contribution] = [contribution, best[key]];
        if (contribution > second[key]) [second[key], contribution] = [contribution, second[key]];
        if (contribution > third[key]) third[key] = contribution;
      }
    }
  }
  const evidence: [number, number][] = [];
  for (const key of touched) {
    const support = best[key] + second[key] + third[key];
    if (!second[key] || support < 0.35) continue;
    const score = support / Math.sqrt(radius);
    peak[key] = Math.max(peak[key], score);
    evidence.push([key, score]);
  }
  return evidence;
}

// March around the occupied cells, cutting each corner at its midpoint.
// Shared sides meet exactly. At a diagonal contact, turn left to keep the
// two islands separate. Positive loops are exteriors, negative ones holes.
function polygons(cells: number[], owners: Uint16Array, id: number): Footprint {
  const stride = 2 * width + 2;
  const next = new Map<number, number>();
  const steps = [1, stride, -1, -stride];
  const neighbours = [1, width, -1, -width];
  for (const key of cells) {
    const c = (2 * Math.floor(key / width) + 1) * stride + 2 * (key % width) + 1;
    for (let i = 0; i < 4; i++) {
      const normal = steps[i], along = steps[(i + 1) % 4];
      const side = neighbours[i], forward = neighbours[(i + 1) % 4];
      if (owners[key + side] === id) continue;
      const edge = c + normal;
      if (owners[key + forward] !== id) next.set(edge, c + along);
      else if (owners[key + forward + side] === id) next.set(edge, c + 2 * normal + along);
      else next.set(edge, edge + 2 * along);
    }
  }
  const result: Footprint = [], holes: Ring[] = [];
  for (const start of next.keys()) {
    let edge = start, area = 0;
    const ring: Ring = [];
    do {
      const end = next.get(edge)!;
      next.delete(edge);
      const x = edge % stride, y = Math.floor(edge / stride);
      area += x * Math.floor(end / stride) - y * (end % stride);
      ring.push([+(west + x * dx / 2).toFixed(4), +(south + y * dy / 2).toFixed(4)]);
      edge = end;
    } while (edge !== start);
    ring.push(ring[0]);
    if (area < 0) holes.push(ring);
    else if (area >= 24) result.push([ring]); // omit isolated specks below three cells
  }
  for (const hole of holes) {
    const [x, y] = hole[0];
    const parent = result.find(([outer]) => {
      let inside = false;
      for (let i = 1; i < outer.length; i++) {
        const [a, b] = outer[i - 1], [c, d] = outer[i];
        if ((b > y) !== (d > y) && x < a + (y - b) * (c - a) / (d - b)) inside = !inside;
      }
      return inside;
    });
    parent?.push(hole);
  }
  return result;
}

function allocate(candidates: RegionSummaryDto[], traffic: Map<string, number>): Map<string, Footprint> {
  const peak = new Float32Array(size);
  const evidence = candidates.map(region => {
    const sites = sitesFor(region, traffic);
    if (sites.length < 3) return [];
    const radius = Math.min(75, 10 + 15 * Math.log10(region.packetsTotal));
    return scoreSites(sites, radius, peak);
  });
  // Keep corroborated scopes with at least 95% of the strongest local
  // signal. Each outline uses its own mask so shared cells survive tracing.
  const mask = new Uint16Array(size);
  return new Map(candidates.map(({ name }, i) => {
    const cells: number[] = [];
    for (const [key, score] of evidence[i]) {
      if (score < peak[key] * 0.95) continue;
      mask[key] = i + 1;
      cells.push(key);
    }
    return [name, polygons(cells, mask, i + 1)];
  }));
}

export function regionFootprints(regions: RegionSummaryDto[]): Map<string, Footprint> {
  const eligible = regions.filter(region => region.packetsTotal >= 4)
    .sort((a, b) => b.packetsTotal - a.packetsTotal || a.name.localeCompare(b.name));
  // Separate administrative channels are visible on selection. They should
  // never displace the regular service areas in the overview.
  const traffic = new Map<string, number>();
  for (const region of eligible) {
    if (region.name.endsWith('-admin')) continue;
    for (const { nodeId, packets } of region.members) {
      traffic.set(nodeId, (traffic.get(nodeId) ?? 0) + packets);
    }
  }
  const result = allocate(eligible.filter(region => !region.name.endsWith('-admin')), traffic);
  for (const region of eligible) {
    if (region.name.endsWith('-admin')) result.set(region.name, allocate([region], traffic).get(region.name)!);
  }
  return result;
}
