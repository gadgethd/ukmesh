// Natural Earth Admin 0 1:10m, uk-operational-v1. The display coastline is
// simplified separately. Admission always uses the unrounded site coordinates.
export function boundary(encoded: string[]) {
  // Integer differences in millionths of a degree preserve every pinned vertex.
  const polygons = encoded.map(line => {
    const prior = [0, 0];
    const ring = line.split(' ').map((value, i) => (prior[i % 2] += Number(value)) / 1e6);
    const xs = ring.filter((_, i) => i % 2 === 0);
    const ys = ring.filter((_, i) => i % 2 === 1);
    // Only the edges in this latitude band can cross the ray to the east.
    // This also bounds work when testing a whole directory of public nodes.
    const bands = new Map<number, number[]>();
    for (let i = 0; i < ring.length; i += 2) {
      const y = ring[i + 1], nextY = ring[(i + 3) % ring.length];
      for (let b = Math.floor(Math.min(y, nextY) * 10); b <= Math.floor(Math.max(y, nextY) * 10); b++) {
        const edges = bands.get(b) ?? [];
        edges.push(i);
        bands.set(b, edges);
      }
    }
    return { ring, bands, west: Math.min(...xs), east: Math.max(...xs), south: Math.min(...ys), north: Math.max(...ys) };
  });

  function contains(lat: number, lon: number) {
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) return false;
    let inside = false;
    for (const { ring, bands, west, east, north, south } of polygons) {
      if (lon < west || lon > east || lat < south || lat > north) continue;
      // Even-odd parity across all rings also accounts for enclaves.
      for (const i of bands.get(Math.floor(lat * 10)) ?? []) {
        const j = (i + 2) % ring.length;
        const ax = ring[i], ay = ring[i + 1], bx = ring[j], by = ring[j + 1];
        if (lat >= Math.min(ay, by) && lat <= Math.max(ay, by)
          && lon >= Math.min(ax, bx) && lon <= Math.max(ax, bx)
          && (lon - ax) * (by - ay) === (lat - ay) * (bx - ax)) return true;
        if ((ay > lat) !== (by > lat) && lon < ax + (bx - ax) * (lat - ay) / (by - ay)) inside = !inside;
      }
    }
    return inside;
  }
  return { polygons, contains };
}
