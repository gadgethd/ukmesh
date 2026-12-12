import { useCallback, useEffect, useState } from 'react';
import * as maplibregl from './maplibre.js';
import { EmbeddedMap } from './EmbeddedMap.js';
import { DEFAULT_CENTER } from './mapConfig.js';
import {
  hasCoordinates,
  buildTopologyLinksGeoJSON,
  buildTopologyNodesGeoJSON,
  type TopologyMapLink,
  type TopologyMapNode,
} from './topologyOverlay.js';

const TOPOLOGY_LINK_HALO_LAYER = 'topology-links-halo';
const TOPOLOGY_LINK_LAYER = 'topology-links';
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
      addTopologyLayer(map, {
        ...topologyLinkLayerBase,
        id: TOPOLOGY_LINK_LAYER,
        paint: {
          'line-color': ['get', 'color'],
          'line-width': ['get', 'width'],
          'line-opacity': ['get', 'opacity'],
        },
      });
      addTopologyLayer(map, {
        id: TOPOLOGY_NODE_HIT_LAYER,
        type: 'circle',
        source: 'topology-nodes',
        paint: {
          'circle-radius': ['interpolate', ['linear'], ['zoom'], 6, 10, 10, 14, 14, 18],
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
          'circle-radius': ['+', ['get', 'radius'], 5],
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
            'interpolate', ['linear'], ['get', 'degree'],
            0, 3.5, 1, 4.5, 4, 6, 10, 8, 24, 11,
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
            ['get', 'selected'], '#ffffff',
            ['get', 'bridge'], '#f59e0b',
            ['get', 'isolated'], '#d7e8f7',
            '#020617',
          ],
          'circle-stroke-width': [
            'case',
            ['get', 'selected'], 2.5,
            ['get', 'bridge'], 2.2,
            1.2,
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
      if (typeof nodeId === 'string' && nodeId.length > 0) onNodeSelect(nodeId);
    };
    const tip = new maplibregl.Popup({ closeButton: false, offset: 12, focusAfterOpen: false });
    const handlePointerEnter = (event: maplibregl.MapLayerMouseEvent) => {
      map.getCanvas().style.cursor = 'pointer';
      const props = event.features?.[0]?.properties;
      if (props) tip.setLngLat(event.lngLat).setText(`${props['label']} · ${props['degree']} links`).addTo(map);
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
          TOPOLOGY_LINK_HALO_LAYER,
        ]) {
          if (map.getLayer(layerId)) map.removeLayer(layerId);
        }
        if (map.getSource('topology-nodes')) map.removeSource('topology-nodes');
        if (map.getSource('topology-links')) map.removeSource('topology-links');
      } catch { /* EmbeddedMap owns final map teardown */ }
    };
  }, [map, onNodeSelect]);

  useEffect(() => {
    if (!map.getStyle()) return;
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
  const positionedNodeCount = nodes.filter(hasCoordinates).length;
  useEffect(() => {
    if (!map) return;
    const selected = nodes.find(node => node.nodeId === selectedNodeId);
    if (selected && hasCoordinates(selected)) {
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
      map.fitBounds(bounds, { padding: { top: 44, bottom: 56, left: 24, right: 24 }, maxZoom: 10, duration: 0 });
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
      <div className="topology-page__map-meta" aria-live="polite">
        <strong>{nodes.find(n => n.nodeId === selectedNodeId)?.name ?? 'Live topology'}</strong>
        <span>{positionedNodeCount} mapped repeaters · {links.length} observed relationships</span>
        <span>{strongOnly ? 'Showing multibyte-backed relationships' : 'Select a dot to trace its links · Zoom for names'}</span>
      </div>
      <div className="topology-page__map-legend" aria-label="Topology map legend">
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--link" /> Thicker lines · more observations</span>
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--strong" /> Multibyte evidence</span>
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--bridge" /> Likely bridge</span>
        <span><i className="topology-page__legend-swatch topology-page__legend-swatch--isolated" /> Isolated</span>
      </div>
    </div>
  );
}
