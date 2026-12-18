/** Tiny anonymous fixture for clean checkouts. The deployed archive stays outside Git. */
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

export function example(directory) {
  const write = (name, value) => writeFileSync(join(directory, name + '.json'), JSON.stringify(value));
  const sites = Array.from({ length: 16 }, (_, id) => ({
    name: 'Example relay ' + (id + 1),
    lat: 53 + Math.floor(id / 4) / 10, lon: -2 + id % 4 / 10,
    lastHeard: '16:' + (30 - id), counts: Array.from({ length: 12 }, (_, i) => (id + i) % 6),
  }));
  write('records', sites.slice(0, 12).map((site, id) => ({ ...site, id })));
  write('repeater-directory', sites.slice(12).map((site, i) => ({ ...site, id: i + 12 })));
  write('recent-records', sites.slice(0, 5).map(({ name, lastHeard }, index) => ({ name, lastHeard, index })));
  const cells = new Map();
  for (const { lat, lon } of sites) {
    const y = Math.round(lat * 10), x = Math.round(lon / 0.15);
    const key = y + ',' + x;
    const cell = cells.get(key) ?? [y, x, 0];
    cell[2]++;
    cells.set(key, cell);
  }
  write('density', [...cells.values()]);
  write('relay-areas', sites.map(({ lat, lon }) => [lat, lon, 16, 10]));
  write('region-snapshot', [{
    name: 'example', packetsTotal: 40,
    members: sites.map(({ lat, lon }) => ({ nodeId: lat + '_' + lon, lat, lon, role: 2, packets: 16, isBridge: false })),
    footprint: [[[[-2, 53], [-2, 53.3], [-1.7, 53.3], [-1.7, 53], [-2, 53]]]],
  }]);
  write('repeater-paths', {
    nodes: sites.map(({ name, lat, lon }) => ({ name, lat, lon })),
    edges: sites.slice(1).map((_, i) => [i, i + 1, 12, 7, 5]),
  });
}
