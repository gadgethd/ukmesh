import { regionFromHash } from './regionUrlState.js';

// Translate public map bookmarks into the CoreScope hash without forwarding unrelated URL data.
export function mountedMap(source: string, search: string, hash = ''): string {
  const [path, defaults] = source.split('?');
  const params = new URLSearchParams(defaults);
  const query = new URLSearchParams(search);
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
