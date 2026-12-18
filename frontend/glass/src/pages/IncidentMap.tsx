import { useEffect, useMemo, useState } from 'react';
import { EmbeddedMap } from '../components/Map/EmbeddedMap.js';
import { LngLatBounds, NavigationControl, type Map as MapView } from '../components/Map/maplibre.js';
import { useOverlaySource } from '../components/Map/useOverlaySource.js';
import { useCommittedRef } from '../hooks/useCommittedRef.js';
import { circlePolygon, type SpamOriginGroup, type SpamZone } from '../features/spam/mapModel.js';

const initialView = { lat: 54, lon: -2.5, zoom: 4.6, minZoom: 2 };
const summaryLayers = ['zones-fill'];
const detailLayers = ['zone-fill'];
type Props = { groups: readonly SpamOriginGroup[] } | { zone: SpamZone; active: boolean };

/** Use only the coarse areas already supplied to the report. No incident IDs,
 * channels or messages need to enter the renderer or its workers. */
export function IncidentMap(props: Props) {
  const [map, setMap] = useState<MapView | null>(null);
  const groups = 'groups' in props ? props.groups : undefined;
  const zone = 'zone' in props ? props.zone : undefined;
  const active = 'active' in props ? props.active : false;
  const detail = !!zone;
  const source = detail ? 'zone' : 'zones';
  const { polygons, centres, bounds } = useMemo(() => {
    const areas = zone ? [{ zone, active, count: 1 }] : (groups ?? []).map(group =>
      ({ zone: group.zone, active: group.active, count: group.incidentIds.length }));
    const bounds = new LngLatBounds();
    const polygons: GeoJSON.FeatureCollection = { type: 'FeatureCollection', features: [] };
    const centres: GeoJSON.FeatureCollection = { type: 'FeatureCollection', features: [] };
    for (const { zone: { lat, lon, radiusKm }, active, count } of areas) {
      const ring = circlePolygon(lat, lon, radiusKm);
      for (const [x, y] of ring) bounds.extend([x, y]);
      const properties = { color: active ? '#ff3860' : '#ffb300', label: count + (count === 1 ? ' incident' : ' incidents') };
      polygons.features.push({ type: 'Feature', properties, geometry: { type: 'Polygon', coordinates: [ring] } });
      centres.features.push({ type: 'Feature', properties, geometry: { type: 'Point', coordinates: [lon, lat] } });
    }
    return { polygons, centres, bounds };
  }, [groups, zone, active]);
  const latestBounds = useCommittedRef(bounds);
  useOverlaySource(map, source, polygons);
  useOverlaySource(map, 'centres', centres);
  useEffect(() => {
    if (!map) return;
    const install = () => {
      if (!map.getStyle() || map.getLayer(source + '-fill')) return;
      const before = map.getStyle().layers.find(layer => layer.type === 'symbol')?.id;
      map.addLayer({ id: source + '-fill', type: 'fill', source,
        paint: { 'fill-color': ['get', 'color'], 'fill-opacity': detail ? 0.2 : 0.16 } }, before);
      map.addLayer({ id: source + '-outline', type: 'line', source,
        paint: { 'line-color': ['get', 'color'], 'line-width': 1.5, 'line-opacity': detail ? 0.85 : 0.75 } }, before);
      if (detail) {
        map.addLayer({ id: 'zone-center', type: 'circle', source: 'centres',
          paint: { 'circle-radius': 4, 'circle-color': ['get', 'color'], 'circle-stroke-color': '#0a1628', 'circle-stroke-width': 1.5 } });
      } else if (map.getStyle().glyphs) {
        map.addLayer({ id: 'zones-count', type: 'symbol', source: 'centres',
          layout: { 'text-field': ['get', 'label'], 'text-size': 12, 'text-font': ['Noto Sans Regular'], 'text-padding': 8 },
          paint: { 'text-color': '#f0f6ff', 'text-halo-color': '#0a1628', 'text-halo-width': 2 } });
      }
    };
    install();
    map.on('style.load', install);
    const navigation = new NavigationControl({ showCompass: false });
    map.addControl(navigation, 'top-right');
    // Fit once, keeping the user's viewport on confidence changes and refresh.
    if (!latestBounds.current.isEmpty()) map.fitBounds(latestBounds.current, { padding: 40, maxZoom: detail ? 10 : 8, duration: 0 });
    return () => {
      map.off('style.load', install);
      if (map.hasControl(navigation)) map.removeControl(navigation);
    };
  }, [map, detail, source, latestBounds]);
  return <EmbeddedMap initialView={initialView} scopeKey={source} onMapReady={setMap}
    featureLayers={detail ? detailLayers : summaryLayers}
    emptyMessage={polygons.features.length ? undefined : 'No estimated origins for these reports.'}/>;
}
