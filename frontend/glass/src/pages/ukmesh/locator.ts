import { rings } from './coastline.js';

export const project = (lat: number, lon: number) => [(lon + 6.9) * 43, (56.3 - lat) * 70];
// Fit every GBR polygon including Rockall, with the main island group centred.
export const locatorViewBox = [-308, -330, 916, 792];

const polygons = rings.map(ring => {
  const xs = ring.filter((_, i) => i % 2 === 0);
  const ys = ring.filter((_, i) => i % 2 === 1);
  return { ring, west: Math.min(...xs), east: Math.max(...xs), north: Math.min(...ys), south: Math.max(...ys) };
});

// Test the original coordinates, before rounding can move a site across a border.
export function inUnitedKingdom(lat: number, lon: number) {
  const [x, y] = project(lat, lon);
  return polygons.some(({ ring, west, east, north, south }) => {
    if (x < west || x > east || y < north || y > south) return false;
    let inside = false;
    for (let i = 0, j = ring.length - 2; i < ring.length; j = i, i += 2) {
      const ax = ring[i], ay = ring[i + 1], bx = ring[j], by = ring[j + 1];
      if ((ay > y) !== (by > y) && x < ax + (bx - ax) * (y - ay) / (by - ay)) inside = !inside;
    }
    return inside;
  });
}
