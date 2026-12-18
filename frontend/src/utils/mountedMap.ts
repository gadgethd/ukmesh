import { regionFromHash } from './regionUrlState.js';

// Translate public map bookmarks into the CoreScope hash without forwarding unrelated URL data.
export function mountedMap(source: string, search: string, hash = ''): string {
  const [path, defaults] = source.split('?');
  const params = new URLSearchParams(defaults);
  // Keep old ?node=…&map=… bookmarks working. Only a hash-mounted destination
  // can safely receive a viewport passed in the new browser-only fragment.
  const legacy = new URLSearchParams(search);
  const fragment = path.endsWith('#/live') && hash.startsWith('#?') && !legacy.has('node') && !legacy.has('map')
    ? new URLSearchParams(hash.slice(2)) : undefined;
  const query = fragment && fragment.getAll('node').length === 1 && /^[a-f0-9]{64}$/i.test(fragment.get('node')!)
    && fragment.getAll('map').length <= 1 ? fragment : legacy;
  const region = regionFromHash(hash);
  if (region) params.set('region', region);
  const node = query.get('node');
  if (node && /^[a-f0-9]{64}$/i.test(node)) params.set('node', node);
  const coords = query.get('map')?.split(',');
  if (coords?.length === 3 && coords.every(value => value.trim() && Number.isFinite(Number(value)))) {
    const [lat, lon, zoom] = coords.map(Number);
    if (Math.abs(lat) <= 90 && Math.abs(lon) <= 180 && zoom >= 0 && zoom <= 22) {
      params.set('lat', String(lat));
      params.set('lon', String(lon));
      params.set('zoom', String(zoom));
    }
  }
  return params.size ? path + '?' + params.toString() : source;
}
