import { useCallback, useEffect, useState } from 'react';
import * as maplibregl from './maplibre.js';
import { loadFallbackCities } from './basemapFallback.js';
import { EmbeddedMap } from './EmbeddedMap.js';
import { useCommittedRef } from '../../hooks/useCommittedRef.js';
import { hasCoordinates, regionPolygons } from '../../features/regions/model.js';
import {
  buildRegionAreasGeoJSON,
  buildRegionRepeatersGeoJSON,
  buildUnattributedGeoJSON,
  type RegionRepeaterFilters,
} from './regionOverlay.js';
import type { RegionRepeater, RegionSummary, UnattributedCluster } from '../../features/regions/model.js';

const REGION_AREAS_FILL_LAYER = 'region-areas-fill';
const REGION_AREAS_LINE_LAYER = 'region-areas-line';
const REGION_REPEATER_HIT_LAYER = 'region-repeater-hit';
const REGION_REPEATER_HALO_LAYER = 'region-repeater-halo';
const REGION_REPEATER_LAYER = 'region-repeater';
const REGIONS_INITIAL_VIEW = { lat: 54.6, lon: -3, zoom: 5, minZoom: 3 } as const;
const UNATTRIBUTED_SOURCE = 'region-unattributed';
const UNATTRIBUTED_FILL_LAYER = 'region-unattributed-fill';
const UNATTRIBUTED_LINE_LAYER = 'region-unattributed-line';
const UNATTRIBUTED_LABEL_LAYER = 'region-unattributed-label';

type RegionsMapProps = {
  onCities: (features: GeoJSON.Feature[]) => void;
  focus?: { lat: number; lon: number } | undefined;
  regions: readonly RegionSummary[];
  repeaters: readonly RegionRepeater[];
  shapesVisible: boolean;
  repeatersVisible: boolean;
  unattributed: readonly UnattributedCluster[];
  unattributedVisible: boolean;
  roleFilter: 'repeaters' | 'all';
  statusFilter: 'all' | 'green' | 'red';
  regionFilter: string | null;
  memberIds: ReadonlySet<string> | null;
  selectedRegion: string | null;
  selectedNodeId: string | null;
  network?: string;
  observer?: string;
  privacyGeneration: number;
  onRegionSelect: (region: string) => void;
  onRepeaterSelect: (nodeId: string) => void;
  onShowLayers?: () => void;
};

type RegionsMapOverlayProps = Omit<RegionsMapProps, 'network' | 'observer' | 'privacyGeneration' | 'onCities'> & {
  map: maplibregl.Map;
};

function getFirstSymbolLayerId(map: maplibregl.Map): string | undefined {
  for (const layer of map.getStyle().layers) {
    if (layer.type === 'symbol') return layer.id;
  }
  return undefined;
}

function addRegionsLayer(map: maplibregl.Map, layer: maplibregl.LayerSpecification): void {
  if (map.getLayer(layer.id)) return;
  const beforeId = getFirstSymbolLayerId(map);
  if (beforeId) map.addLayer(layer, beforeId);
  else map.addLayer(layer);
}

const regionAreaBase = {
  type: 'fill' as const,
  source: 'region-areas',
};

const regionLineBase = {
  type: 'line' as const,
  source: 'region-areas',
  layout: {
    'line-cap': 'round' as const,
    'line-join': 'round' as const,
  },
};

const regionRepeaterBase = {
  type: 'circle' as const,
  source: 'region-repeaters',
};

function RegionsMapOverlay({
  map,
  regions,
  repeaters,
  shapesVisible,
  repeatersVisible,
  unattributed,
  unattributedVisible,
  roleFilter,
  statusFilter,
  regionFilter,
  memberIds,
  selectedRegion,
  selectedNodeId,
  onRegionSelect,
  onRepeaterSelect,
}: RegionsMapOverlayProps): null {
  const [styleGeneration, setStyleGeneration] = useState(0);
  // A URL change can replace the navigation callbacks. Do not tear down
  // the map layers and controls just to attach new handlers.
  const selectArea = useCommittedRef(onRepeaterSelect);
  const selectRegion = useCommittedRef(onRegionSelect);
  useEffect(() => {
    const install = () => {
      // A replacement style can still be fetching when this effect mounts.
      // getStyle() is absent until its JSON is installed; isStyleLoaded() also
      // waits for tiles/images and is too strict for adding application layers.
      if (!map.getStyle()) return;
      if (!map.getSource('region-areas')) map.addSource('region-areas', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });
      if (!map.getSource('region-repeaters')) map.addSource('region-repeaters', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });
      if (!map.getSource(UNATTRIBUTED_SOURCE)) map.addSource(UNATTRIBUTED_SOURCE, {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });

      addRegionsLayer(map, {
        ...regionAreaBase,
        id: REGION_AREAS_FILL_LAYER,
        paint: {
          'fill-color': ['get', 'color'],
          'fill-opacity': ['get', 'fill_opacity'],
        },
      });
      addRegionsLayer(map, {
        ...regionLineBase,
        id: REGION_AREAS_LINE_LAYER,
        paint: {
          'line-color': ['get', 'color'],
          'line-width': ['get', 'line_width'],
          'line-opacity': ['get', 'line_opacity'],
        },
      });
      addRegionsLayer(map, {
        ...regionRepeaterBase,
        id: REGION_REPEATER_HIT_LAYER,
        paint: {
          'circle-radius': ['interpolate', ['linear'], ['zoom'], 5, 9, 8, 11, 12, 15],
          'circle-color': '#ffffff',
          'circle-opacity': 0,
          'circle-stroke-opacity': 0,
        },
      });
      addRegionsLayer(map, {
        ...regionRepeaterBase,
        id: REGION_REPEATER_HALO_LAYER,
        minzoom: 7,
        paint: {
          'circle-radius': ['+', ['get', 'radius'], 5],
          'circle-color': [
            'case',
            ['get', 'selected'], '#f8fafc',
            ['==', ['get', 'status'], 'green'], '#22c55e',
            '#ef4444',
          ],
          'circle-opacity': ['case', ['get', 'selected'], 0.3, 0.08],
          'circle-blur': 0.55,
        },
      });
      addRegionsLayer(map, {
        ...regionRepeaterBase,
        id: REGION_REPEATER_LAYER,
        paint: {
          'circle-radius': [
            'interpolate', ['linear'], ['zoom'],
            3, 1.3,
            5, ['case', ['==', ['get', 'status'], 'green'], 2.5, 2],
            8, ['case', ['==', ['get', 'status'], 'green'], 5.4, 4.2],
            12, ['case', ['==', ['get', 'status'], 'green'], 7.5, 6],
          ],
          'circle-color': [
            'case',
            ['get', 'selected'], '#f8fafc',
            ['==', ['get', 'status'], 'green'], '#22c55e',
            '#ef4444',
          ],
          'circle-opacity': [
            'case',
            ['get', 'selected'], 1,
            ['==', ['get', 'tier'], 'confirmed'], 0.95,
            ['==', ['get', 'tier'], 'probable'], 0.8,
            ['==', ['get', 'tier'], 'single'], 0.55,
            0.72,
          ],
          'circle-stroke-color': [
            'case',
            ['get', 'selected'], '#ffffff',
            ['==', ['get', 'status'], 'green'], '#052e16',
            '#450a0a',
          ],
          'circle-stroke-width': ['interpolate', ['linear'], ['zoom'], 4, 0.5, 8, ['case', ['get', 'selected'], 2.4, 1.1]],
          'circle-stroke-opacity': 0.92,
        },
      });

      addRegionsLayer(map, {
        id: UNATTRIBUTED_FILL_LAYER,
        type: 'fill',
        source: UNATTRIBUTED_SOURCE,
        paint: {
          'fill-color': '#fbbf24',
          'fill-opacity': 0.15,
        },
      });
      addRegionsLayer(map, {
        id: UNATTRIBUTED_LINE_LAYER,
        type: 'line',
        source: UNATTRIBUTED_SOURCE,
        layout: { 'line-cap': 'round', 'line-join': 'round' },
        paint: {
          'line-color': '#fbbf24',
          'line-width': 2,
          'line-opacity': 0.8,
          'line-dasharray': [2, 2],
        },
      });
      addRegionsLayer(map, {
        id: UNATTRIBUTED_LABEL_LAYER,
        minzoom: 5,
        type: 'symbol',
        source: UNATTRIBUTED_SOURCE,
        layout: {
          'text-field': ['get', 'label'],
          'text-font': ['Noto Sans Regular'],
          'text-size': 10.5,
          'text-anchor': 'center',
          'text-allow-overlap': false,
        },
        paint: {
          'text-color': '#e2e8f0',
          'text-halo-color': '#020617',
          'text-halo-width': 1.6,
        },
      });

      // Reapply current data, selection and visibility even if their React
      // dependencies did not change while setStyle removed the old sources.
      setStyleGeneration(generation => generation + 1);
    };
    map.on('style.load', install);
    install();

    const handleRepeaterClick = (event: maplibregl.MapLayerMouseEvent) => {
      const nodeId = event.features?.[0]?.properties?.['node_id'];
      if (typeof nodeId === 'string' && nodeId.length > 0) selectArea.current(nodeId);
    };
    const handleAreaClick = (event: maplibregl.MapLayerMouseEvent) => {
      // A repeater dot sitting inside a shape must win over the shape itself.
      if (map.queryRenderedFeatures(event.point, { layers: [REGION_REPEATER_HIT_LAYER] }).length > 0) return;
      const region = event.features?.[0]?.properties?.['region'];
      if (typeof region === 'string' && region.length > 0) selectRegion.current(region);
    };
    const handlePointerEnter = () => { map.getCanvas().style.cursor = 'pointer'; };
    const handlePointerLeave = () => { map.getCanvas().style.cursor = ''; };
    map.on('click', REGION_REPEATER_HIT_LAYER, handleRepeaterClick);
    map.on('click', REGION_AREAS_FILL_LAYER, handleAreaClick);
    map.on('mouseenter', REGION_REPEATER_HIT_LAYER, handlePointerEnter);
    map.on('mouseleave', REGION_REPEATER_HIT_LAYER, handlePointerLeave);
    map.on('mouseenter', REGION_AREAS_FILL_LAYER, handlePointerEnter);
    map.on('mouseleave', REGION_AREAS_FILL_LAYER, handlePointerLeave);

    const navigation = new maplibregl.NavigationControl({ showCompass: false });
    map.addControl(navigation, 'top-right');

    return () => {
      map.off('style.load', install);
      map.off('click', REGION_REPEATER_HIT_LAYER, handleRepeaterClick);
      map.off('click', REGION_AREAS_FILL_LAYER, handleAreaClick);
      map.off('mouseenter', REGION_REPEATER_HIT_LAYER, handlePointerEnter);
      map.off('mouseleave', REGION_REPEATER_HIT_LAYER, handlePointerLeave);
      map.off('mouseenter', REGION_AREAS_FILL_LAYER, handlePointerEnter);
      map.off('mouseleave', REGION_AREAS_FILL_LAYER, handlePointerLeave);
      try { map.removeControl(navigation); } catch { /* map may already be removing */ }
      try {
        for (const layerId of [
          REGION_REPEATER_LAYER,
          REGION_REPEATER_HALO_LAYER,
          REGION_REPEATER_HIT_LAYER,
          REGION_AREAS_LINE_LAYER,
          REGION_AREAS_FILL_LAYER,
          UNATTRIBUTED_LABEL_LAYER,
          UNATTRIBUTED_LINE_LAYER,
          UNATTRIBUTED_FILL_LAYER,
        ]) {
          if (map.getLayer(layerId)) map.removeLayer(layerId);
        }
        if (map.getSource('region-repeaters')) map.removeSource('region-repeaters');
        if (map.getSource('region-areas')) map.removeSource('region-areas');
        if (map.getSource(UNATTRIBUTED_SOURCE)) map.removeSource(UNATTRIBUTED_SOURCE);
      } catch { /* EmbeddedMap owns final map teardown */ }
    };
  }, [map, selectArea, selectRegion]);

  useEffect(() => {
    if (styleGeneration === 0 || !map.getStyle()) return;
    const areasSource = map.getSource('region-areas') as maplibregl.GeoJSONSource | undefined;
    areasSource?.setData(buildRegionAreasGeoJSON(regions, selectedRegion));
  }, [map, styleGeneration, regions, selectedRegion]);

  useEffect(() => {
    if (styleGeneration === 0 || !map.getStyle()) return;
    const repeatersSource = map.getSource('region-repeaters') as maplibregl.GeoJSONSource | undefined;
    if (!repeatersSource) return;
    const filters: RegionRepeaterFilters = {
      roleFilter,
      statusFilter,
      regionFilter,
      memberIds,
      selectedNodeId,
    };
    const featureCollection = buildRegionRepeatersGeoJSON(repeaters, filters);
    // Radius is a data-driven paint input, so carry a fixed per-feature radius.
    repeatersSource.setData({
      ...featureCollection,
      features: featureCollection.features.map((feature) => ({
        ...feature,
        properties: { ...feature.properties, radius: feature.properties['status'] === 'green' ? 4.5 : 3.8 },
      })),
    });
  }, [map, styleGeneration, repeaters, roleFilter, statusFilter, regionFilter, memberIds, selectedNodeId]);

  useEffect(() => {
    if (styleGeneration === 0 || !map.getStyle()) return;
    const unattributedSource = map.getSource(UNATTRIBUTED_SOURCE) as maplibregl.GeoJSONSource | undefined;
    unattributedSource?.setData(buildUnattributedGeoJSON(unattributed));
  }, [map, styleGeneration, unattributed]);

  useEffect(() => {
    if (styleGeneration === 0 || !map.getStyle()) return;
    for (const [layerId, visible] of [
      [REGION_AREAS_FILL_LAYER, shapesVisible],
      [REGION_AREAS_LINE_LAYER, shapesVisible],
      [REGION_REPEATER_HIT_LAYER, repeatersVisible],
      [REGION_REPEATER_HALO_LAYER, repeatersVisible],
      [REGION_REPEATER_LAYER, repeatersVisible],
      [UNATTRIBUTED_FILL_LAYER, unattributedVisible],
      [UNATTRIBUTED_LINE_LAYER, unattributedVisible],
      [UNATTRIBUTED_LABEL_LAYER, unattributedVisible],
    ] as const) {
      if (map.getLayer(layerId)) {
        map.setLayoutProperty(layerId, 'visibility', visible ? 'visible' : 'none');
      }
    }
  }, [map, styleGeneration, shapesVisible, repeatersVisible, unattributedVisible]);

  return null;
}

export function RegionsMap({
  focus,
  onCities,
  regions,
  repeaters,
  shapesVisible,
  repeatersVisible,
  unattributed,
  unattributedVisible,
  roleFilter,
  statusFilter,
  regionFilter,
  memberIds,
  selectedRegion,
  selectedNodeId,
  network,
  observer,
  privacyGeneration,
  onRegionSelect,
  onRepeaterSelect,
  onShowLayers,
}: RegionsMapProps): React.ReactElement {
  const [map, setMap] = useState<maplibregl.Map | null>(null);
  const handleMapReady = useCallback((nextMap: maplibregl.Map | null) => setMap(nextMap), []);
  const selected = regions.find(region => region.name === selectedRegion);
  const node = repeaters.find(repeater => repeater.nodeId === selectedNodeId);
  const hasShape = selected ? Boolean(selected.footprint?.length)
    : regions.some(region => !region.name.endsWith('-admin') && region.footprint?.length);
  const showKey = network === 'ukmesh-archive' && repeatersVisible && repeaters.length > 0;
  const hidden = !showKey && !(shapesVisible && hasShape) && (!shapesVisible || !repeatersVisible);
  const fitSelection = useCallback(() => {
    if (!map) return;
    const bounds = new maplibregl.LngLatBounds();
    if (node && hasCoordinates(node)) {
      bounds.extend([node.lon, node.lat]);
    } else if (selected && (shapesVisible || network !== 'ukmesh-archive')) {
      const areas = regionPolygons(selected);
      if (areas.length) {
        for (const [outer] of areas) for (const point of outer!) bounds.extend(point);
      } else if (network !== 'ukmesh-archive') {
        for (const member of selected.members) {
          if (hasCoordinates(member)) bounds.extend([member.lon, member.lat]);
        }
      }
    }
    if (!node && network === 'ukmesh-archive') {
      // Some remote members sit outside the contiguous region polygons.
      // Keep both the footprint and every displayed area in view.
      if (shapesVisible && !selected) {
        for (const region of regions) {
          if (region.name.endsWith('-admin')) continue;
          for (const [outer] of regionPolygons(region)) for (const point of outer!) bounds.extend(point);
        }
      }
      if (repeatersVisible) {
        for (const area of repeaters) if (hasCoordinates(area)) bounds.extend([area.lon,area.lat]);
      }
    }
    if (bounds.isEmpty()) {
      bounds.extend([-8.7, 49.8]);
      bounds.extend([2, 60.9]);
    }
    map.fitBounds(bounds, { padding: { top: 48, bottom: showKey ? 86 : 58, left: 28, right: 28 }, maxZoom: network === 'ukmesh-archive' ? 9 : node ? 12 : 10, duration: 0 });
  }, [map, selected, node, network, regions, repeaters, shapesVisible, repeatersVisible, showKey]);
  useEffect(() => {
    void loadFallbackCities().then(data => onCities(data.features)).catch(() => {});
  }, [onCities]);
  useEffect(() => {
    if (!map) return;
    // Observation delivers the initial size as well as subsequent resizes.
    const observer = new ResizeObserver(fitSelection);
    observer.observe(map.getContainer());
    return () => observer.disconnect();
  }, [map, fitSelection]);
  useEffect(() => {
    if (focus) map?.jumpTo({ center: [focus.lon, focus.lat], zoom: 8 });
  }, [map, focus]);

  return (
    <div className="regions-page__map" aria-label="MeshCore region scoping map">
      <EmbeddedMap
        initialView={REGIONS_INITIAL_VIEW}
        scopeKey={`${network ?? 'ukmesh'}:${observer ?? ''}:${privacyGeneration}`}
        onMapReady={handleMapReady}
      />
      {map && (
        <RegionsMapOverlay
          map={map}
          regions={regions}
          repeaters={repeaters}
          shapesVisible={shapesVisible}
          repeatersVisible={repeatersVisible}
          unattributed={unattributed}
          unattributedVisible={unattributedVisible}
          roleFilter={roleFilter}
          statusFilter={statusFilter}
          regionFilter={regionFilter}
          memberIds={memberIds}
          selectedRegion={selectedRegion}
          selectedNodeId={selectedNodeId}
          onRegionSelect={onRegionSelect}
          onRepeaterSelect={onRepeaterSelect}
        />
      )}
      {map && (
        <button type="button" className="regions-page__fit" onClick={fitSelection}>
          {node ? 'Centre on area' : selected ? 'Fit region' : network === 'ukmesh-archive' ? 'Fit map' : 'Fit UK'}
        </button>
      )}
      {showKey && <div className="regional-key">
        <strong>Observed relay areas</strong>
        {repeaters.some(area => area.scopedPackets > 0) && <span>Scoped traffic</span>}
        {repeaters.some(area => !area.scopedPackets) && <span className="regional-unscoped">Unscoped only</span>}
      </div>}
      {hidden && onShowLayers &&
        <button type="button" className="site-btn site-btn--ghost regional-show" onClick={onShowLayers}>Show layers</button>}
    </div>
  );
}
