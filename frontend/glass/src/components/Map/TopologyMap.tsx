import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import * as maplibregl from './maplibre.js';
import { EmbeddedMap } from './EmbeddedMap.js';
import { DEFAULT_CENTER } from './mapConfig.js';
import { minimumEachWay } from '../../pages/ukmesh/archivedTopology.js';
import {
  hasCoordinates,
  observedLinkColour,
  buildTopologyLinksGeoJSON,
  buildTopologyNodesGeoJSON,
  type TopologyMapLink,
  type TopologyMapNode,
} from './topologyOverlay.js';

const TOPOLOGY_LINK_HALO_LAYER = 'topology-links-halo';
const TOPOLOGY_LINK_LAYER = 'topology-links';
const TOPOLOGY_LIMITED_LAYER = 'topology-links-limited';
const TOPOLOGY_NODE_HIT_LAYER = 'topology-node-hit';
const TOPOLOGY_NODE_HALO_LAYER = 'topology-node-halo';
const TOPOLOGY_NODE_LAYER = 'topology-node';
const TOPOLOGY_INITIAL_VIEW = { lat: DEFAULT_CENTER[0], lon: -3, zoom: 5, minZoom: 3 } as const;

type TopologyMapProps = {
  region: string;
  nodes: readonly TopologyMapNode[];
  links: readonly TopologyMapLink[];
  selectedNodeId: string | null;
  bridgeNodeIds: ReadonlySet<string>;
  isolatedNodeIds: ReadonlySet<string>;
  strongOnly: boolean;
  network?: string;
  observer?: string;
  privacyGeneration: number;
  onNodeSelect: (nodeId: string) => void;
};

type TopologyMapOverlayProps = Omit<TopologyMapProps, 'region' | 'network' | 'observer' | 'privacyGeneration' | 'onNodeSelect'> & {
  map: maplibregl.Map;
  onNodeSelect: (nodeId: string) => void;
};

function getFirstSymbolLayerId(map: maplibregl.Map): string | undefined {
  const layers = map.getStyle().layers;
  for (const layer of layers) {
    if (layer.type === 'symbol') return layer.id;
  }
  return undefined;
}

function addTopologyLayer(map: maplibregl.Map, layer: maplibregl.LayerSpecification): void {
  if (map.getLayer(layer.id)) return;
  const beforeId = getFirstSymbolLayerId(map);
  if (beforeId) map.addLayer(layer, beforeId);
  else map.addLayer(layer);
}

const topologyLinkLayerBase = {
  type: 'line' as const,
  source: 'topology-links',
  layout: {
    'line-cap': 'round' as const,
    'line-join': 'round' as const,
  },
};

function TopologyMapOverlay({
  map,
  nodes,
  links,
  selectedNodeId,
  bridgeNodeIds,
  isolatedNodeIds,
  strongOnly,
  onNodeSelect,
}: TopologyMapOverlayProps): null {
  const [styleGeneration, setStyleGeneration] = useState(0);
  // Changing a selection updates the current route, never the native map controls.
  const select = useRef(onNodeSelect);
  useLayoutEffect(() => { select.current = onNodeSelect; }, [onNodeSelect]);
  useEffect(() => {
    const install = () => {
      if (!map.getStyle()) return;
      if (!map.getSource('topology-links')) map.addSource('topology-links', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });
      if (!map.getSource('topology-nodes')) map.addSource('topology-nodes', {
        type: 'geojson',
        data: { type: 'FeatureCollection', features: [] },
      });

      addTopologyLayer(map, {
        ...topologyLinkLayerBase,
        id: TOPOLOGY_LINK_HALO_LAYER,
        paint: {
          'line-color': ['get', 'color'],
          'line-width': ['+', ['get', 'width'], 4],
          'line-opacity': ['get', 'halo_opacity'],
        },
      });
      for (const limited of [true, false]) {
        addTopologyLayer(map, {
          ...topologyLinkLayerBase,
          id: limited ? TOPOLOGY_LIMITED_LAYER : TOPOLOGY_LINK_LAYER,
          filter: ['==', ['get', 'limited'], limited],
          paint: {
            'line-color': ['get', 'color'],
            'line-width': ['interpolate', ['linear'], ['zoom'], 4, ['*',0.46,['get', 'width']], 8, ['*',0.76,['get','width']], 11, ['get','width']],
            'line-opacity': ['get', 'opacity'],
            ...(limited && { 'line-dasharray': [3, 2.5] }),
          },
        });
      }
      addTopologyLayer(map, {
        id: TOPOLOGY_NODE_HIT_LAYER,
        type: 'circle',
        source: 'topology-nodes',
        paint: {
          'circle-radius': ['interpolate', ['linear'], ['zoom'], 4, 5, 6, 8, 10, 14, 14, 18],
          'circle-color': '#ffffff',
          'circle-opacity': 0,
          'circle-stroke-opacity': 0,
        },
      });
      addTopologyLayer(map, {
        id: TOPOLOGY_NODE_HALO_LAYER,
        type: 'circle',
        source: 'topology-nodes',
        paint: {
          'circle-radius': [
            'interpolate', ['linear'], ['zoom'],
            4, ['interpolate', ['linear'], ['get', 'degree'], 0, 3, 12, 7, 24, 10],
            8, ['interpolate', ['linear'], ['get', 'degree'], 0, 6, 12, 12, 24, 15],
            12, ['interpolate', ['linear'], ['get', 'degree'], 0, 8, 12, 14, 24, 17],
          ],
          'circle-color': [
            'case',
            ['get', 'selected'], '#22e0ff',
            ['get', 'bridge'], '#f59e0b',
            '#00c4ff',
          ],
          'circle-opacity': [
            'case',
            ['get', 'selected'], 0.32,
            ['get', 'bridge'], 0.22,
            0.08,
          ],
          'circle-blur': 0.55,
        },
      });
      addTopologyLayer(map, {
        id: TOPOLOGY_NODE_LAYER,
        type: 'circle',
        source: 'topology-nodes',
        paint: {
          'circle-radius': [
            'interpolate', ['linear'], ['zoom'],
            4, ['case', ['get','selected'], 6, ['interpolate', ['linear'], ['get', 'degree'], 0, 1.5, 6, 2.8, 24, 4.8]],
            7, ['case', ['get','selected'], 8, ['interpolate', ['linear'], ['get', 'degree'], 0, 2.9, 6, 4.5, 24, 7.5]],
            11, ['case', ['get','selected'], 10, ['interpolate', ['linear'], ['get', 'degree'], 0, 4.5, 6, 6.5, 24, 10]],
          ],
          'circle-color': [
            'case',
            ['get', 'selected'], '#f8fafc',
            ['get', 'bridge'], '#fbbf24',
            '#00c4ff',
          ],
          'circle-opacity': ['case', ['get', 'isolated'], 0, 1],
          'circle-stroke-color': [
            'case',
            ['get', 'selected'], '#0cd6fc',
            ['get', 'bridge'], '#512c03',
            ['get', 'isolated'], '#d7e8f7',
            '#020617',
          ],
          'circle-stroke-width': [
            'interpolate', ['linear'], ['zoom'],
            4, ['case', ['get','selected'], 2.3, 0.6],
            9, ['case', ['get','selected'], 2.8, 1.4],
          ],
          'circle-stroke-opacity': 0.92,
        },
      });
      if (map.getStyle().glyphs && !map.getLayer('topology-names')) {
        map.addLayer({
          id: 'topology-names', source: 'topology-nodes', type: 'symbol',
          layout: {
            'text-field': ['step', ['zoom'], ['case', ['get', 'selected'], ['get', 'label'], ''], 7, ['get', 'label']],
            'text-font': ['Noto Sans Regular'], 'text-size': 12, 'text-padding': 5,
            'text-variable-anchor': ['top', 'bottom', 'left', 'right'], 'text-radial-offset': 1,
            'symbol-sort-key': ['case', ['get', 'selected'], -10000, ['-', 0, ['get', 'degree']]],
          },
          paint: { 'text-color': '#ffffff', 'text-halo-color': '#061322', 'text-halo-width': 2 },
        });
      }
      setStyleGeneration(value => value + 1);
    };
    install();
    map.on('style.load', install);

    const handleNodeClick = (event: maplibregl.MapLayerMouseEvent) => {
      const nodeId = event.features?.[0]?.properties?.['node_id'];
      if (typeof nodeId === 'string' && nodeId.length > 0) select.current(nodeId);
    };
    const tip = new maplibregl.Popup({ closeButton: false, offset: 12, focusAfterOpen: false });
    const handlePointerEnter = (event: maplibregl.MapLayerMouseEvent) => {
      map.getCanvas().style.cursor = 'pointer';
      const props = event.features?.[0]?.properties;
      if (props) {
        const note = props['bridge'] ? ' · Bridge in this sample' : '';
        const links = props['degree'] === 1 ? 'link' : 'links';
        tip.setLngLat(event.lngLat).setText(`${props['name'] || props['label']} · ${props['degree']} ${links}${note}`).addTo(map);
      }
    };
    const handlePointerLeave = () => { map.getCanvas().style.cursor = ''; tip.remove(); };
    map.on('click', TOPOLOGY_NODE_HIT_LAYER, handleNodeClick);
    map.on('mouseenter', TOPOLOGY_NODE_HIT_LAYER, handlePointerEnter);
    map.on('mouseleave', TOPOLOGY_NODE_HIT_LAYER, handlePointerLeave);

    const navigation = new maplibregl.NavigationControl({ showCompass: false });
    map.addControl(navigation, 'top-right');

    return () => {
      handlePointerLeave();
      map.off('style.load', install);
      map.off('click', TOPOLOGY_NODE_HIT_LAYER, handleNodeClick);
      map.off('mouseenter', TOPOLOGY_NODE_HIT_LAYER, handlePointerEnter);
      map.off('mouseleave', TOPOLOGY_NODE_HIT_LAYER, handlePointerLeave);
      try { map.removeControl(navigation); } catch { /* map may already be removing */ }
      try {
        for (const layerId of [
          'topology-names',
          TOPOLOGY_NODE_LAYER,
          TOPOLOGY_NODE_HALO_LAYER,
          TOPOLOGY_NODE_HIT_LAYER,
          TOPOLOGY_LINK_LAYER,
          TOPOLOGY_LIMITED_LAYER,
          TOPOLOGY_LINK_HALO_LAYER,
        ]) {
          if (map.getLayer(layerId)) map.removeLayer(layerId);
        }
        if (map.getSource('topology-nodes')) map.removeSource('topology-nodes');
        if (map.getSource('topology-links')) map.removeSource('topology-links');
      } catch { /* EmbeddedMap owns final map teardown */ }
    };
  }, [map]);

  useEffect(() => {
    if (styleGeneration === 0 || !map.getStyle()) return;
    const linksSource = map.getSource('topology-links') as maplibregl.GeoJSONSource | undefined;
    const nodesSource = map.getSource('topology-nodes') as maplibregl.GeoJSONSource | undefined;
    linksSource?.setData(buildTopologyLinksGeoJSON(nodes, links, selectedNodeId, strongOnly));
    nodesSource?.setData(buildTopologyNodesGeoJSON(nodes, selectedNodeId, bridgeNodeIds, isolatedNodeIds));
  }, [map, styleGeneration, nodes, links, selectedNodeId, bridgeNodeIds, isolatedNodeIds, strongOnly]);

  return null;
}

export function TopologyMap({
  region,
  nodes,
  links,
  selectedNodeId,
  bridgeNodeIds,
  isolatedNodeIds,
  strongOnly,
  network,
  observer,
  privacyGeneration,
  onNodeSelect,
}: TopologyMapProps): React.ReactElement {
  const [map, setMap] = useState<maplibregl.Map | null>(null);
  const handleMapReady = useCallback((nextMap: maplibregl.Map | null) => setMap(nextMap), []);
  useEffect(() => {
    if (!map) return;
    const selected = nodes.find(node => node.nodeId === selectedNodeId);
    if (region !== 'archive' && selected && hasCoordinates(selected)) {
      map.jumpTo({ center: [selected.lon, selected.lat], zoom: Math.max(8, map.getZoom()) });
      return;
    }
    const bounds = new maplibregl.LngLatBounds();
    // The public feed includes overseas stations. Start on the UK until a region is chosen.
    if (region === 'all') {
      bounds.extend([-8.7, 49.8]);
      bounds.extend([2, 60.9]);
    } else {
      for (const node of nodes) {
        if (hasCoordinates(node)) bounds.extend([node.lon, node.lat]);
      }
    }
    if (!bounds.isEmpty()) {
      const fit = () => {
        const width = map.getContainer().clientWidth;
        const margin = selected && width > 520 ? 92 : 35;
        map.fitBounds(bounds, {padding: { top: 48, bottom: 68, left: margin, right: margin }, maxZoom: 10, duration: 0});
      };
      // Observation delivers the initial size as well as subsequent resizes.
      const observer = new ResizeObserver(fit);
      observer.observe(map.getContainer());
      return () => observer.disconnect();
    }
  }, [map, nodes, region, selectedNodeId]);

  return (
    <div className="topology-page__map" aria-label="Geographic repeater topology map">
      <EmbeddedMap
        initialView={TOPOLOGY_INITIAL_VIEW}
        scopeKey={`${network ?? 'ukmesh'}:${observer ?? ''}:${privacyGeneration}`}
        onMapReady={handleMapReady}
      />
      {map && (
        <TopologyMapOverlay
          map={map}
          nodes={nodes}
          links={links}
          selectedNodeId={selectedNodeId}
          bridgeNodeIds={bridgeNodeIds}
          isolatedNodeIds={isolatedNodeIds}
          strongOnly={strongOnly}
          onNodeSelect={onNodeSelect}
        />
      )}
      <div className="topology-page__map-legend" aria-label="Topology map legend">
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--strong" /> Repeater</span>
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--bridge" /> Bridge in this sample</span>
        <span><i className="topology-link-sample" style={{ backgroundColor: observedLinkColour(true, !!selectedNodeId) }} /> {minimumEachWay}+ packets each way</span>
        <span><i className="topology-link-sample is-limited" style={{ backgroundColor: observedLinkColour(false, !!selectedNodeId) }} /> Under {minimumEachWay} in at least one direction</span>
      </div>
    </div>
  );
}
