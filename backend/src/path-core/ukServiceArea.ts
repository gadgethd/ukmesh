import { UK_SERVICE_AREA_GRID } from './ukServiceAreaGrid.js';
import { UK_SERVICE_AREA_POLYGONS } from './ukServiceAreaPolygon.js';

type Ring = readonly (readonly [number, number])[];

const OUTSIDE = 0;
const INSIDE = 1;
const BOUNDARY = 2;

const CELLS = Buffer.from(UK_SERVICE_AREA_GRID.cells, 'base64');

function pointInRing(x: number, y: number, ring: Ring): boolean {
  let inside = false;
  let j = ring.length - 1;
  for (let i = 0; i < ring.length; i += 1) {
    const [xi, yi] = ring[i]!;
    const [xj, yj] = ring[j]!;
    if ((yi > y) !== (yj > y) && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) inside = !inside;
    j = i;
  }
  return inside;
}

/**
 * Exact point-in-polygon test against the service-area geometry (holes honoured).
 *
 * Exported so tests can prove the fast grid agrees with it; production code should call
 * {@link isInServiceArea} instead.
 */
export function isInServiceAreaExact(lat: number, lon: number): boolean {
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return false;
  for (const polygon of UK_SERVICE_AREA_POLYGONS) {
    if (!polygon.length || !pointInRing(lon, lat, polygon[0]!)) continue;
    if (!polygon.slice(1).some((hole) => pointInRing(lon, lat, hole))) return true;
  }
  return false;
}

/**
 * True when a coordinate falls inside the UK service area: Great Britain, Northern
 * Ireland, the Isle of Man, Jersey and Guernsey, buffered by 3 km.
 *
 * The buffer is what makes this safe to gate on. The raw coastline puts 29 live UK
 * repeaters (Newbiggin, Selsey, Brixham Berry Head, Sheppey, St Osyth, Hove …) up to
 * 1.9 km offshore, while the nearest non-UK repeaters are 6.9 km out — so 3 km separates
 * them cleanly instead of deleting real nodes.
 *
 * A precomputed 0.05-degree grid answers almost every query in constant time; the 3.1 %
 * of cells that straddle the boundary fall back to exact point-in-polygon.
 */
export function isInServiceArea(lat: number, lon: number): boolean {
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return false;

  // floor, never round: the grid stores cells indexed from their lower-left corner.
  const col = Math.floor((lon - UK_SERVICE_AREA_GRID.minLon) / UK_SERVICE_AREA_GRID.step);
  const row = Math.floor((lat - UK_SERVICE_AREA_GRID.minLat) / UK_SERVICE_AREA_GRID.step);
  if (
    col < 0 || row < 0
    || col >= UK_SERVICE_AREA_GRID.width || row >= UK_SERVICE_AREA_GRID.height
  ) {
    return false;
  }

  const state = CELLS[row * UK_SERVICE_AREA_GRID.width + col];
  if (state === OUTSIDE) return false;
  if (state === INSIDE) return true;
  if (state === BOUNDARY) return isInServiceAreaExact(lat, lon);
  return false;
}
