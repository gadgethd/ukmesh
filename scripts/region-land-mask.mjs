// Rebuild the ~3 km scanlines from the site's Natural Earth basemap.
// Each row stores successive [start, end) ranges of land cell indices.
import { readFileSync, writeFileSync } from 'node:fs';
const land = JSON.parse(readFileSync(new URL('../frontend/public/basemap/uk-land.geojson', import.meta.url)));
const west = -12, south = 49, dx = 0.05, dy = 0.03;
const cities = JSON.parse(readFileSync(new URL('../frontend/public/basemap/uk-cities.geojson', import.meta.url)));
const places = Object.fromEntries(cities.features.map(({properties, geometry}) =>
  [properties.name.toLowerCase().replace(/[^a-z]/g, ''), geometry.coordinates]));
const rows = [], ireland = [];
for (let y = 0; south + y * dy < 62; y++) {
  const lat = south + (y + 0.5) * dy;
  const row = [], island = [];
  for (const { geometry } of land.features) {
    if (geometry.type !== 'Polygon') throw new Error('Expected land polygons');
    // Exclude continental Europe and offshore islands east of Great Britain.
    if (geometry.coordinates[0].some(([lon]) => lon > 2)) continue;
    for (const ring of geometry.coordinates) {
      // The island containing Dublin should not supply land cells in Britain.
      const irish = ring.every(([lon]) => lon < -5) && ring.some(([lon]) => lon < -9);
      for (let i = 1; i < ring.length; i++) {
        const [x, a] = ring[i - 1], [u, b] = ring[i];
        if ((a > lat) === (b > lat)) continue;
        const lon = x + (lat - a) * (u - x) / (b - a);
        (irish ? island : row).push(Math.round((lon - west) / dx));
      }
    }
  }
  ireland.push(island.sort((a, b) => a - b));
  rows.push(row.sort((a, b) => a - b));
}
writeFileSync(new URL('../backend/src/regions/land.json', import.meta.url),
  JSON.stringify({ west, south, dx, dy, rows, ireland, places }) + '\n');
