import { useEffect, useRef, useState } from 'react';
import { EmbeddedMap } from '../components/Map/EmbeddedMap.js';
import { LngLatBounds, Marker, NavigationControl, type GeoJSONSource, type Map as MapView } from '../components/Map/maplibre.js';
import { circlePolygon } from '../features/spam/mapModel.js';

// Broad illustrative areas on the Midlands / Welsh border. No real incident,
// receiver position or sender location enters this component.
const view = { lat: 52.5, lon: -2.3, zoom: 6.2, minZoom: 4 };
const zones = [
  { lat: 52.8, lon: -1.55, radiusKm: 38 },
  { lat: 52.18, lon: -3.22, radiusKm: 47 },
];
const rings = zones.map(z => circlePolygon(z.lat, z.lon, z.radiusKm));
const extent = new LngLatBounds();
for (const ring of rings) for (const [lon, lat] of ring) extent.extend([lon, lat]);

function fit(map: MapView) {
  map.fitBounds(extent, { padding: 34, maxZoom: 8, duration: 0 });
}

function features(showLow: boolean, selected: number): GeoJSON.FeatureCollection {
  return {
    type: 'FeatureCollection',
    features: rings.slice(0, showLow ? 2 : 1).map((coordinates, i) => ({
      type: 'Feature', geometry: { type: 'Polygon', coordinates: [coordinates] },
      properties: { selected: i === selected, colour: i === 0 ? '#ff997e' : '#ffcf75' },
    })),
  };
}

type Props = { showLow: boolean; active: number; select: (index: number) => void };

export function SimulationMap({ showLow, active, select }: Props) {
  const [map, setMap] = useState<MapView | null>(null);
  const markers = useRef<Marker[]>([]);
  const current = useRef({ showLow, active });
  current.current = { showLow, active };

  useEffect(() => {
    if (!map) return;
    const navigation = new NavigationControl({ showCompass: false });
    map.addControl(navigation, 'top-right');
    function install() {
      if (!map || map.getSource('example-reports')) return;
      const state = current.current;
      map.addSource('example-reports', { type: 'geojson', data: features(state.showLow, state.active) });
      const label = map.getStyle().layers.find(layer => layer.type === 'symbol')?.id;
      map.addLayer({ id: 'example-zones', type: 'fill', source: 'example-reports',
        paint: { 'fill-color': ['get', 'colour'], 'fill-opacity': ['case', ['get', 'selected'], 0.23, 0.09] },
      }, label);
      map.addLayer({ id: 'example-boundaries', type: 'line', source: 'example-reports',
        paint: { 'line-color': ['get', 'colour'], 'line-width': ['case', ['get', 'selected'], 2, 1.5] },
      }, label);
    }
    install();
    map.on('style.load', install);
    markers.current = zones.map((zone, i) => {
      const button = document.createElement('button');
      button.className = 'simulation-area';
      button.type = 'button';
      button.textContent = i === 0 ? 'Area A' : 'Area B';
      button.onclick = () => select(i);
      return new Marker({ element: button }).setLngLat([zone.lon, zone.lat]).addTo(map);
    });
    fit(map);
    return () => {
      map.off('style.load', install);
      for (const pin of markers.current) pin.remove();
      markers.current = [];
      if (map.hasControl(navigation)) map.removeControl(navigation);
    };
  }, [map, select]);

  useEffect(() => {
    if (!map) return;
    const source = map.getSource('example-reports') as GeoJSONSource | undefined;
    source?.setData(features(showLow, active));
    markers.current.forEach((marker, index) => {
      const button = marker.getElement();
      button.hidden = index > 0 && !showLow;
      button.setAttribute('aria-pressed', String(index === active));
    });
  }, [map, showLow, active]);

  return <div className="scenario-map" role="region" aria-label="Simulated incident map">
    <EmbeddedMap initialView={view} scopeKey="ukmesh-archive:simulation" onMapReady={setMap}/>
    <button type="button" className="simulation-fit" onClick={() => map && fit(map)}>Fit areas</button>
    <span className="scenario-watermark">Simulation</span>
  </div>;
}
