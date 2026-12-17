import type { Map as MapLibreMap, StyleSpecification } from 'maplibre-gl';
import { BASEMAP_VECTOR_SOURCE_ID } from './basemapHealth.js';
import { buildFallbackStyle, FALLBACK_RASTER_SOURCE_ID, installFallbackMarkers } from './basemapFallback.js';

const land = '#142a39';
const water = '#071522';
const glyphs = 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf';

/** Minimal vector style for the archive overlays. TileJSON supplies the
 * provider's current dated tile URLs, zoom limits and attribution. */
export function archiveBasemap(): StyleSpecification {
  const source = BASEMAP_VECTOR_SOURCE_ID;
  return {
    version: 8,
    glyphs,
    sources: { [source]: { type: 'vector', url: 'https://tiles.openfreemap.org/planet' } },
    layers: [
      { id: 'land', type: 'background', paint: { 'background-color': land } },
      { id: 'water', type: 'fill', source, 'source-layer': 'water',
        paint: { 'fill-color': water, 'fill-antialias': false } },
      { id: 'coast', type: 'line', source, 'source-layer': 'water',
        filter: ['in', 'class', 'ocean', 'sea', 'lake'],
        paint: { 'line-color': '#537d94', 'line-opacity': 0.58,
          'line-width': ['interpolate', ['linear'], ['zoom'], 4, 0.6, 10, 1.1] } },
      { id: 'roads', type: 'line', source, 'source-layer': 'transportation',
        filter: ['in', 'class', 'motorway', 'trunk', 'primary'],
        paint: { 'line-color': '#6d94ab', 'line-opacity': ['interpolate', ['linear'], ['zoom'], 5, 0.18, 10, 0.42],
          'line-width': ['interpolate', ['linear'], ['zoom'], 5, 0.65, 10, 1.2, 15, 2.7] } },
      { id: 'streets', type: 'line', minzoom: 10, source, 'source-layer': 'transportation',
        filter: ['in', 'class', 'secondary', 'tertiary', 'minor'],
        paint: { 'line-color': '#6d94ab', 'line-opacity': 0.2, 'line-width': 0.8 } },
      { id: 'borders', type: 'line', source, 'source-layer': 'boundary',
        filter: ['all', ['<=', 'admin_level', 4], ['!=', 'maritime', 1]],
        paint: { 'line-color': '#9ebed1', 'line-opacity': 0.46, 'line-width': 1, 'line-dasharray': [4, 4] } },
      { id: 'places', type: 'symbol', source, 'source-layer': 'place',
        filter: ['any', ['==', ['get', 'class'], 'city'],
          ['all', ['==', ['get', 'class'], 'town'], ['>=', ['zoom'], 7]],
          ['all', ['==', ['get', 'class'], 'village'], ['>=', ['zoom'], 10]]],
        layout: {
          'text-field': ['coalesce', ['get', 'name:en'], ['get', 'name']],
          'text-font': ['Noto Sans Regular'],
          'text-size': ['match', ['get', 'class'], 'city', 13, 'town', 12, 11],
          'symbol-sort-key': ['get', 'rank'], 'text-padding': 5,
          'text-variable-anchor': ['top', 'bottom', 'left', 'right'], 'text-radial-offset': 0.65,
        },
        paint: { 'text-color': '#cbdae5', 'text-halo-color': '#081c2e', 'text-halo-width': 1.5 } },
    ],
  };
}

/** Reuse the bundled outline and independent streets when vectors fail.
 * Keep the raster subdued so failures don't obscure the network overlay. */
export function archiveFallback(): StyleSpecification {
  const style = buildFallbackStyle('dark');
  // The overlays install optional symbol layers even on the fallback map.
  style.glyphs = glyphs;
  for (const layer of style.layers) {
    if (layer.type === 'background') layer.paint = { 'background-color': water };
    if (layer.type === 'fill') layer.paint = { 'fill-color': land };
    if (layer.type === 'raster' && layer.id === FALLBACK_RASTER_SOURCE_ID) {
      layer.paint = { ...layer.paint, 'raster-opacity': 0.15 };
    }
  }
  return style;
}

// The bundled label set has no collision engine. Prefer larger cities where
// nearby names would overlap, and admit more of them as the user zooms in.
export function archiveLabels(map: MapLibreMap, cities: GeoJSON.FeatureCollection) {
  let remove: (() => void) | undefined;
  const layout = () => {
    const { clientHeight, clientWidth } = map.getContainer();
    const occupied: { x:number; y:number; halfWidth:number }[] = [];
    const features = cities.features.filter(feature => {
      if (feature.geometry.type !== 'Point') return false;
      const point = map.project(feature.geometry.coordinates as [number, number]);
      const halfWidth = String(feature.properties?.name).length * 4.5 + 6;
      const {x,y} = point;
      if (x < halfWidth || x > clientWidth - halfWidth || y < 14 || y > clientHeight - 30) return false;
      if (occupied.some(p => Math.abs(p.y - y) < 19 && Math.abs(p.x - x) < p.halfWidth + halfWidth)) return false;
      occupied.push({ x, y, halfWidth });
      return true;
    });
    remove?.();
    remove = installFallbackMarkers(map, { type:'FeatureCollection', features });
  };
  layout();
  map.on('moveend', layout);
  return () => { map.off('moveend', layout); remove?.(); };
}
