import './basemap-labels.css';
import { useEffect, useRef, useState, useMemo, useCallback } from 'react';
import * as maplibregl from './maplibre.js';
import type { MeshNode } from '../../types/domain.js';
import {
  hasCoords,
  isProhibitedMapNode,
  maskNodePoint,
} from '../../utils/pathing.js';
import { NodeSearch } from './NodeSearch.js';
import { useOverlayStore } from '../../store/overlayStore.js';
import {
  DEFAULT_CENTER,
  DEFAULT_ZOOM,
  MAP_INITIAL_LOAD_TIMEOUT_MS,
  NODE_STALE_AFTER_MS,
  OPENFREEMAP_STYLE_DARK,
  OPENFREEMAP_STYLE_LIGHT,
} from './mapConfig.js';
import type { CustomLosPoint } from '../../types/customLos.js';
import { NodeDock } from './NodeDock.js';
import { fetchNodeLinks, activateNodeLinksScope } from '../../features/map/nodeLinks.js';
import { useNodeLos } from '../../hooks/useNodeLos.js';
import { NodeLegend } from './NodeLegend.js';
import { useLegacyPlanner } from './useLegacyPlanner.js';
import type { MapLibreMapProps } from './types.js';
import type { NodeFeatureProps, NodeLink, PopupNodeView } from '../../features/map/model.js';
import { sampleElevationAt } from '../../utils/terrainSampler.js';
import { computeCustomLos } from '../../utils/customLos.js';
import { scopeKey } from '../../utils/scope.js';
import { createLiveMapSources } from './liveMapSources.js';
import { useCommittedRef } from '../../hooks/useCommittedRef.js';

import { refreshBasemapMetadataUrl, type BasemapPhase } from './basemapHealth.js';
import { buildFallbackStyle } from './basemapFallback.js';
import { bindBasemapRecovery, reattachMapStyle, restoreMapTerrain, setBasemapStyle } from './mapStyleLifecycle.js';

export function MapLibreMap({
  showLinks,
  showTerrain,
  showClientNodes,
  showHexClashes,
  maxHexClashHops,
  viewshedEnabled,
  rfCoverageEnabled,
  selectedRfCoverageNodeKey = null,
  getRfCoverageNodeState,
  onShowRfCoverage,
  onClearRfCoverage,
  initialView,
  selectedNodeId = null,
  onNodeSelect,
  onMapReady,
  mapLight,
  network,
  observer,
  region,
  privacyGeneration,
  showMapChrome = true,
}: MapLibreMapProps) {
  const requestScope = useMemo(() => ({ network, observer, region }), [network, observer, region]);
  const publicScope = { network, observer, region, privacyGeneration };
  const requestScopeKey = scopeKey(publicScope);
  const containerRef = useRef<HTMLDivElement>(null);
  const mapRef = useRef<maplibregl.Map | null>(null);
  const mapLoadedRef = useRef(false);
  const [mapError, setMapError] = useState<string | null>(null);
  const [mapAttempt, setMapAttempt] = useState(0);
  const showLinksRef = useCommittedRef(showLinks);
  const showTerrainRef = useCommittedRef(showTerrain);
  const viewshedEnabledRef = useCommittedRef(viewshedEnabled);
  const mapLightRef = useCommittedRef(mapLight);
  const styleUrlRef = useRef(mapLight ? OPENFREEMAP_STYLE_LIGHT : OPENFREEMAP_STYLE_DARK);
  const hasLoadedStyleRef = useRef(false);
  const setClashPathLines = useOverlayStore((state) => state.setClashPathLines);
  const selectedNodeIdRef = useCommittedRef<string | null>(selectedNodeId);
  const onNodeSelectRef = useCommittedRef(onNodeSelect);

  const customLosNodeClickedRef = useRef(false);
  const [popupLinks, setPopupLinks] = useState<NodeLink[] | null>(null);
  const [focusedPrefix, setFocusedPrefix] = useState<string | null>(null);
  const [focusedNodeId, setFocusedNodeId] = useState<string | null>(null);
  const [focusedPrefixNodeIds, setFocusedPrefixNodeIds] = useState<Set<string> | null>(null);
  const [popupVersion, setPopupVersion] = useState(0);
  const focusTimerRef = useRef<number | null>(null);

  const sourceView = useCommittedRef({ showLinks, showClients: showClientNodes, showClashes: showHexClashes,
    maxClashHops: maxHexClashHops, light: mapLight, focusedNodeId, focusedPrefixNodeIds });
  const [liveSources] = useState(() => createLiveMapSources({
    getMap: () => mapLoadedRef.current ? mapRef.current : null,
    getView: () => sourceView.current,
    onSelectedNodeChange: () => { if (selectedNodeIdRef.current) setPopupVersion(value => value + 1); },
    refreshPlannedLinks: () => updatePlannedLinks(),
  }));
  const refreshMapSources = liveSources.refresh;
  const scheduleRefresh = liveSources.schedule;
  useEffect(() => liveSources.start(), [liveSources]);

  const basemapModeRef = useRef<'remote' | 'fallback'>('remote');
  const basemapNonceRef = useRef(Date.now());
  const basemapPhaseRef = useRef<BasemapPhase>('loading');
  const basemapRetryRef = useRef<() => void>(() => {});
  const basemapStartRef = useRef<() => void>(() => {});
  const mapReadyNotifiedRef = useRef(false);
  const [basemapPhase, setBasemapPhase] = useState<BasemapPhase>('loading');

  // MapLibre's stylesheet is loaded only when the map component mounts, keeping
  // map-specific CSS out of non-map entry points.
  useEffect(() => {
    void import('maplibre-gl/dist/maplibre-gl.css');
  }, []);



  const popupLosActive = useOverlayStore(state => selectedNodeId != null && state.losNodeIds.has(selectedNodeId));
  const popupLosLoading = useOverlayStore(state => selectedNodeId != null && state.losLoadingIds.has(selectedNodeId));
  const handleToggleLos = useNodeLos(publicScope);
  useEffect(() => activateNodeLinksScope(publicScope), [requestScopeKey]);


  const customLosMode = useOverlayStore((state) => state.customLosMode);
  const customLosStart = useOverlayStore((state) => state.customLosStart);
  const setCustomLosMode = useOverlayStore((state) => state.setCustomLosMode);
  const setCustomLosStart = useOverlayStore((state) => state.setCustomLosStart);
  const setCustomLosResult = useOverlayStore((state) => state.setCustomLosResult);
  const clearCustomLos = useOverlayStore((state) => state.clearCustomLos);
  const planRepeaterMode = useOverlayStore((state) => state.planRepeaterMode);
  const plannedRepeaters = useOverlayStore((state) => state.plannedRepeaters);
  const setPlanRepeaterMode = useOverlayStore((state) => state.setPlanRepeaterMode);

  // Stable async handler called by map click handlers (reads state via getState())
  const handleCustomLosPoint = useCallback(async (point: CustomLosPoint) => {
    const { customLosStart: currentStart } = useOverlayStore.getState();
    if (!currentStart) {
      setCustomLosStart(point);
    } else {
      setCustomLosStart(null);
      const segments = await computeCustomLos(currentStart, point);
      setCustomLosResult(segments);
    }
  }, [setCustomLosStart, setCustomLosResult]);

  const handleCustomLosPointRef = useCommittedRef(handleCustomLosPoint);

  const legacy = useLegacyPlanner({ enabled: viewshedEnabled,
    getMap: () => mapLoadedRef.current ? mapRef.current : null,
    getNodes: () => liveSources.getNodes(), getMask: () => liveSources.getMask(),
    isLight: () => mapLightRef.current, linksVisible: () => showLinksRef.current,
    onSelectNode: nodeId => onNodeSelectRef.current?.(nodeId),
  });
  const { updateLinks: updatePlannedLinks, rehydrate: rehydratePlanningLayers } = legacy;

  // Cursor crosshair while in custom LOS mode or plan repeater mode
  useEffect(() => {
    const canvas = mapRef.current?.getCanvas();
    if (!canvas) return;
    canvas.style.cursor = (customLosMode || (viewshedEnabled && planRepeaterMode)) ? 'crosshair' : '';
  }, [viewshedEnabled, customLosMode, planRepeaterMode]);

  // Escape key clears custom LOS mode or plan repeater mode
  useEffect(() => {
    if (!customLosMode && !(viewshedEnabled && planRepeaterMode)) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        if (customLosMode) clearCustomLos();
        if (viewshedEnabled && planRepeaterMode) setPlanRepeaterMode(false);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [viewshedEnabled, customLosMode, planRepeaterMode, clearCustomLos, setPlanRepeaterMode]);


  const clearFocusTimer = useCallback(() => {
    if (focusTimerRef.current !== null) {
      window.clearTimeout(focusTimerRef.current);
      focusTimerRef.current = null;
    }
  }, []);

  const restoreTerrain = useCallback((map: maplibregl.Map, animatePitch = false) => {
    if (showTerrainRef.current) restoreMapTerrain(map, animatePitch);
  }, [showTerrainRef]);

  const rehydrateMapStyle = useCallback((map: maplibregl.Map, animateTerrain = false) => {
    mapLoadedRef.current = true;
    const light = mapLightRef.current;
    reattachMapStyle(map, {
      showLinks: showLinksRef.current,
      light,
      fallback: basemapModeRef.current === 'fallback',
      showTerrain: showTerrainRef.current,
      animateTerrain,
      selectedNodeId: selectedNodeIdRef.current,
      allowsRemoteLabels: () => mapRef.current === map && mapLoadedRef.current
        && basemapModeRef.current === 'remote' && light === mapLightRef.current,
      resetLiveSources: liveSources.reset,
      restorePlanningLayers: () => rehydratePlanningLayers(map),
    });
  }, [liveSources, mapLightRef, rehydratePlanningLayers, selectedNodeIdRef, showLinksRef, showTerrainRef]);

  useEffect(() => {
    scheduleRefresh();
  }, [viewshedEnabled, scheduleRefresh]);

  const handleFocusSamePrefix = useCallback((nodeId: string) => {
    const prefix = nodeId.slice(0, 2).toUpperCase();
    const ids = Array.from(liveSources.getNodes().values())
      .filter((node) => hasCoords(node) && (node.role === undefined || node.role === 2))
      .filter((node) => node.node_id.slice(0, 2).toUpperCase() === prefix)
      .map((node) => node.node_id);
    clearFocusTimer();
    setFocusedPrefix(prefix);
    setFocusedNodeId(nodeId);
    setFocusedPrefixNodeIds(new Set(ids.length > 0 ? ids : [nodeId]));
    // Auto-clear after 10s
    focusTimerRef.current = window.setTimeout(() => {
      setFocusedPrefix(null);
      setFocusedNodeId(null);
      setFocusedPrefixNodeIds(null);
      focusTimerRef.current = null;
    }, 10_000);
  }, [clearFocusTimer]);

  useEffect(() => () => {
    clearFocusTimer();
    liveSources.cancel();
  }, [clearFocusTimer]);


  useEffect(() => {
    if (!containerRef.current) return;
    setMapError(null);
    hasLoadedStyleRef.current = false;
    styleUrlRef.current = mapLight ? OPENFREEMAP_STYLE_LIGHT : OPENFREEMAP_STYLE_DARK;

    let map: maplibregl.Map;
    try {
      map = new maplibregl.Map({
        container: containerRef.current,
        style: mapLight ? OPENFREEMAP_STYLE_LIGHT : OPENFREEMAP_STYLE_DARK,
        center: initialView ? [initialView.lon, initialView.lat] : [DEFAULT_CENTER[1], DEFAULT_CENTER[0]],
        zoom: initialView?.zoom ?? DEFAULT_ZOOM,
        maxPitch: 0,
        minZoom: 6,
        transformRequest: (url) => ({ url: refreshBasemapMetadataUrl(url, basemapNonceRef.current) }),
      });
    } catch (error) {
      console.error('[map] initialization failed:', error);
      setMapError('The map could not start. Check that WebGL is enabled in your browser, then retry.');
      return;
    }

    mapRef.current = map;
    let loadTimer: number | undefined;
    let waitingForLoad = true;
    const watchLoading = () => {
      waitingForLoad = true;
      window.clearTimeout(loadTimer);
      loadTimer = window.setTimeout(() => {
        // A loaded style with a retrying basemap is handled by the basemap chip;
        // the blocking modal is for a map that cannot load at all.
        if (hasLoadedStyleRef.current && basemapPhaseRef.current === 'retrying') return;
        setMapError('The map is taking too long to load. Check your connection, then retry.');
      }, MAP_INITIAL_LOAD_TIMEOUT_MS);
    };
    const handleIdle = () => {
      if (!map.loaded()) return;
      waitingForLoad = false;
      window.clearTimeout(loadTimer);
      // While the bundled fallback stands in for a basemap that never loaded,
      // keep the blocking notice (and its Retry) visible.
      if (basemapModeRef.current !== 'fallback') setMapError(null);
    };
    const handleContextLost = () => {
      if (mapRef.current !== map) return;
      mapLoadedRef.current = false;
      setMapError('The browser lost the map graphics connection. Retry to reload the map.');
    };
    const handleStyleLoading = () => {
      if (mapRef.current === map) mapLoadedRef.current = Boolean(map.getStyle());
    };

    let interactionsInstalled = false;
    const notifyMapReady = () => {
      if (mapReadyNotifiedRef.current) return;
      mapReadyNotifiedRef.current = true;
      // The node detail dock is an overlay, so selection must never reserve
      // camera padding or shift the visible map.
      map.setPadding({ top: 0, right: 0, bottom: 0, left: 0 });
      onMapReady?.(map);
    };


    const recovery = bindBasemapRecovery(map, {
      isCurrent: () => mapRef.current === map,
      mapLightRef, styleUrlRef, mapLoadedRef, hasLoadedStyleRef,
      basemapModeRef, basemapNonceRef, basemapPhaseRef, setBasemapPhase,
      watchLoading, rehydrateMapStyle, installInteractionHandlers, notifyMapReady,
    });
    basemapRetryRef.current = recovery.retry;
    basemapStartRef.current = recovery.restartHealth;
    const handleError = (event: maplibregl.ErrorEvent) => {
      if (!recovery.handleError(event) && waitingForLoad) {
        setMapError('The map could not load. Check your connection, then retry.');
      }
    };
    watchLoading();
    map.on('idle', handleIdle);
    map.on('error', handleError);
    map.on('webglcontextlost', handleContextLost);
    map.on('styledataloading', handleStyleLoading);
    map.on('webglcontextrestored', watchLoading);

    function installInteractionHandlers() {
      if (interactionsInstalled) return;
      interactionsInstalled = true;

      map.on('click', 'planned-pins-dot', (e) => {
        if (!viewshedEnabledRef.current) return;
        // Click a planned pin (in any mode) to open its popup with coords,
        // predicted links, and a remove action.
        const feature = e.features?.[0];
        if (!feature) return;
        const planId = (feature.properties as { plan_id: string }).plan_id;
        const coords = (feature.geometry as GeoJSON.Point).coordinates as [number, number];
        customLosNodeClickedRef.current = true; // prevent general map-click from placing a new pin
        legacy.open(planId, { lng: coords[0], lat: coords[1] });
      });

      map.on('click', 'node-dots-hit', (e) => {
        const feature = e.features?.[0];
        if (!feature) return;
        const props = feature.properties as Pick<NodeFeatureProps, 'node_id' | 'is_prohibited'>;

        // In plan repeater mode, node clicks place a repeater on the node's location
        if (viewshedEnabledRef.current && useOverlayStore.getState().planRepeaterMode) {
          customLosNodeClickedRef.current = true;
          if (legacy.canPlace()) {
            const node = liveSources.getNodes().get(props.node_id);
            if (node && hasCoords(node)) {
              void legacy.place(node.lat, node.lon);
            }
          }
          return;
        }

        // In custom LOS mode, intercept node clicks as point picks
        if (useOverlayStore.getState().customLosMode) {
          customLosNodeClickedRef.current = true; // always consume to prevent map-click firing
          if (!props.is_prohibited) {
            const node = liveSources.getNodes().get(props.node_id);
            if (node && hasCoords(node)) {
              void handleCustomLosPointRef.current({ lat: node.lat, lon: node.lon, elevation_m: node.elevation_m ?? 0 });
            }
          }
          return;
        }

        // MapLibre serialises properties to JSON strings for non-primitive types,
        // but all our props are primitives so this is safe.
        setPopupLinks(null);
        onNodeSelectRef.current?.(props.node_id);
      });

      // General map click — used for custom LOS mode and plan repeater placement on empty areas
      map.on('click', (e) => {
        const { lng, lat } = e.lngLat;
        // A node/pin layer click already handled this event — read and clear the
        // flag up-front so it can never persist into a later background click.
        const consumed = customLosNodeClickedRef.current;
        customLosNodeClickedRef.current = false;

        if (viewshedEnabledRef.current && useOverlayStore.getState().planRepeaterMode) {
          if (consumed) return;
          if (legacy.canPlace()) {
            void legacy.place(lat, lng);
          }
          return;
        }

        if (!useOverlayStore.getState().customLosMode) {
          // Not in a special picking mode: a click on empty map deselects the
          // current node (closes the docked detail panel), matching the intuition
          // that clicking away dismisses the selection.
          if (!consumed && selectedNodeIdRef.current) onNodeSelectRef.current?.(null);
          return;
        }
        if (consumed) return; // Node dot / planned pin already handled above
        void sampleElevationAt(lng, lat).then((elevation_m) => {
          void handleCustomLosPointRef.current({ lat, lon: lng, elevation_m });
        });
      });

      // Make cursor a pointer over node dots and planned pins
      map.on('mouseenter', 'node-dots-hit', () => {
        map.getCanvas().style.cursor = 'pointer';
      });
      map.on('mouseleave', 'node-dots-hit', () => {
        map.getCanvas().style.cursor = (viewshedEnabledRef.current && useOverlayStore.getState().planRepeaterMode) || useOverlayStore.getState().customLosMode ? 'crosshair' : '';
      });
      map.on('mouseenter', 'planned-pins-dot', () => {
        map.getCanvas().style.cursor = 'pointer';
      });
      map.on('mouseleave', 'planned-pins-dot', () => {
        map.getCanvas().style.cursor = viewshedEnabledRef.current && useOverlayStore.getState().planRepeaterMode ? 'crosshair' : '';
      });
    }

    return () => {
      window.clearTimeout(loadTimer);
      map.off('idle', handleIdle);
      map.off('error', handleError);
      map.off('webglcontextlost', handleContextLost);
      map.off('styledataloading', handleStyleLoading);
      map.off('webglcontextrestored', watchLoading);
      mapLoadedRef.current = false;
      hasLoadedStyleRef.current = false;
      mapReadyNotifiedRef.current = false;
      liveSources.cancel();
      recovery.dispose();
      basemapRetryRef.current = () => {};
      // A remount while the fallback was showing must not leave the chip up.
      setBasemapPhase('loading');
      basemapStartRef.current = () => {};
      setClashPathLines([]);
      map.remove();
      mapRef.current = null;
    };

  // Initial theme is captured on mount; subsequent theme changes are applied by
  // the dedicated theme effect without rebuilding the MapLibre instance.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mapAttempt, initialView, onMapReady, onNodeSelect, refreshMapSources, rehydrateMapStyle, setClashPathLines]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    if (basemapModeRef.current === 'fallback') {
      // Rebuild the bundled fallback in the new palette; style.load rehydrates
      // the application layers and the offline city labels.
      try {
        setBasemapStyle(map, buildFallbackStyle(mapLight ? 'light' : 'dark'), basemapNonceRef.current);
      } catch {
        // Ignore: the map is being torn down.
      }
      return;
    }
    const targetStyle = mapLight ? OPENFREEMAP_STYLE_LIGHT : OPENFREEMAP_STYLE_DARK;
    if (!mapLoadedRef.current || styleUrlRef.current === targetStyle) return;

    styleUrlRef.current = targetStyle;
    mapLoadedRef.current = false;
    basemapStartRef.current();
    setBasemapStyle(map, targetStyle, basemapNonceRef.current);
  }, [mapLight]);


  useEffect(() => {
    updatePlannedLinks();
    scheduleRefresh({ nodes: true, links: true, plannedLinks: true, clash: true });
  }, [showLinks, scheduleRefresh, updatePlannedLinks]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoadedRef.current) return;
    if (showTerrain) {
      restoreTerrain(map, true);
    } else {
      map.setTerrain(null);
      if (map.getLayer('hillshade')) map.removeLayer('hillshade');
      map.setSky({});
      if (map.getSource('terrain-dem')) map.removeSource('terrain-dem');
      const finish = () => { if (!showTerrainRef.current) map.setMaxPitch(0); };
      map.once('moveend', finish);
      map.easeTo({ pitch: 0, duration: 400 });
      return () => { map.off('moveend', finish); };
    }
  }, [restoreTerrain, showTerrain]);

  useEffect(() => {
    scheduleRefresh({ nodes: true });
  }, [showClientNodes, scheduleRefresh]);

  useEffect(() => {
    scheduleRefresh({ nodes: true, clash: true });
  }, [showHexClashes, scheduleRefresh]);

  useEffect(() => {
    scheduleRefresh({ nodes: true, clash: true });
  }, [maxHexClashHops, scheduleRefresh]);


  useEffect(() => {
    scheduleRefresh({ nodes: true, clash: true });
  }, [focusedNodeId, focusedPrefixNodeIds, scheduleRefresh]);


  const getNode = useCallback((nodeId: string): MeshNode | undefined => {
    return liveSources.getNodes().get(nodeId);
  }, []);

  useEffect(() => {
    if (!selectedNodeId) { setPopupLinks(null); return; }
    const node = getNode(selectedNodeId);
    if (!node) return;
    let cancelled = false;
    setPopupLinks(null);
    void fetchNodeLinks(selectedNodeId, publicScope)
      .then((rows) => { if (!cancelled) setPopupLinks(rows); })
      .catch(() => { if (!cancelled) setPopupLinks([]); });
    return () => { cancelled = true; };
  }, [getNode, requestScope, requestScopeKey, selectedNodeId]);

  // Highlight the selected node on the map (bright recolour + ring). Cleared
  // when no selection. Uses setFilter so we never rebuild the whole node source.
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !mapLoadedRef.current || !map.getLayer('node-dots-selected')) return;
    const filter: maplibregl.FilterSpecification = ['==', ['get', 'node_id'], selectedNodeId ?? '__none__'];
    map.setFilter('node-dots-selected-halo', filter);
    map.setFilter('node-dots-selected', filter);
  }, [selectedNodeId, popupVersion]);

  // Resolve popup props from current nodes map
  const popupNodeProps = useMemo((): PopupNodeView | null => {
    if (!selectedNodeId) return null;
    const node = getNode(selectedNodeId);
    if (!node || !hasCoords(node)) return null;
    const now = Date.now();
    const ageMs = now - new Date(node.last_seen).getTime();
    const masked = maskNodePoint(node as MeshNode & { lat: number; lon: number }, liveSources.getMask());
    return {
      props: {
        node_id: node.node_id,
        name: node.name ?? null,
        role: node.role ?? 2,
        is_online: node.is_online,
        is_stale: ageMs > NODE_STALE_AFTER_MS,
        is_prohibited: isProhibitedMapNode(node),
        replay_active: liveSources.getReplayNodes()?.has(node.node_id.toLowerCase()) ?? false,
        replay_mode: liveSources.getReplayNodes() !== null,
        hex_clash_state: null,
        visible: true,
        last_seen: node.last_seen,
        public_key: node.public_key ?? null,
        advert_count: node.advert_count ?? null,
        elevation_m: node.elevation_m ?? null,
        hardware_model: node.hardware_model ?? null,
      },
      maskedLat: masked[0],
      maskedLon: masked[1],
    };
  }, [selectedNodeId, popupVersion, getNode]);

  const popupSamePrefixCount = useMemo(() => {
    if (!selectedNodeId) return 1;
    const prefix = selectedNodeId.slice(0, 2).toUpperCase();
    return Array.from(liveSources.getNodes().values()).filter(
      (node) => hasCoords(node)
        && (node.role === undefined || node.role === 2)
        && node.node_id.slice(0, 2).toUpperCase() === prefix,
    ).length || 1;
  }, [selectedNodeId, popupVersion]);


  return (
    <div className="map-area" data-basemap-state={basemapPhase} style={{ position: 'relative', width: '100%', height: '100%' }}>
      {showMapChrome && <NodeSearch map={mapRef.current} scope={publicScope} onNodeSelect={onNodeSelect} />}
      {showMapChrome && <NodeLegend mapLight={mapLight} />}
      <div ref={containerRef} style={{ width: '100%', height: '100%' }} />
      {mapError && (
        <div role="alert" style={{
          position: 'absolute', top: '50%', left: '50%', transform: 'translate(-50%, -50%)',
          zIndex: 3, width: 'min(360px, 85%)', padding: 16, borderRadius: 6,
          background: '#07101d', color: '#f8fafc', border: '1px solid #64748b',
        }}>
          <p style={{ margin: '0 0 12px' }}>{mapError}</p>
          <button type="button" onClick={() => setMapAttempt(attempt => attempt + 1)}>Retry map</button>
        </div>
      )}

      {/* Map tool buttons */}
      {showMapChrome && <div className="map-tools">
        <button
          type="button"
          className={`map-tools__btn${customLosMode ? ' map-tools__btn--active' : ''}`}
          onClick={(e) => { e.stopPropagation(); if (customLosMode) clearCustomLos(); else { setPlanRepeaterMode(false); setCustomLosMode(true); } }}
          onMouseDown={(e) => e.stopPropagation()}
          onMouseUp={(e) => e.stopPropagation()}
        >
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="2" x2="12" y2="6"/><line x1="12" y1="18" x2="12" y2="22"/><line x1="2" y1="12" x2="6" y2="12"/><line x1="18" y1="12" x2="22" y2="12"/></svg>
          LOS
        </button>
        {viewshedEnabled && (
          <button
            type="button"
            className={`map-tools__btn${planRepeaterMode ? ' map-tools__btn--active' : ''}`}
            onClick={(e) => {
              e.stopPropagation();
              if (planRepeaterMode) { setPlanRepeaterMode(false); } else { clearCustomLos(); setPlanRepeaterMode(true); }
            }}
            onMouseDown={(e) => e.stopPropagation()}
            onMouseUp={(e) => e.stopPropagation()}
          >
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/></svg>
            Repeater
          </button>
        )}
      </div>}

      {/* Basemap health: visible only while recovering or on the offline fallback */}
      {showMapChrome && (basemapPhase === 'retrying' || basemapPhase === 'fallback') && (
        <div
          className={`map-basemap-status map-basemap-status--${basemapPhase}`}
          role="status"
          aria-live="polite"
        >
          <span className="map-basemap-status__text">
            {basemapPhase === 'retrying'
              ? 'Reloading basemap…'
              : 'Using backup basemap'}
          </span>
          {basemapPhase === 'fallback' && (
            <button
              type="button"
              className="map-basemap-status__retry"
              onClick={(event) => {
                event.stopPropagation();
                basemapRetryRef.current();
              }}
            >
              Retry
            </button>
          )}
        </div>
      )}

      {/* Custom LOS status hint */}
      {showMapChrome && customLosMode && (
        <div
          style={{
            position: 'absolute', bottom: 40, left: '50%', transform: 'translateX(-50%)',
            background: 'rgba(0,0,0,0.75)', color: '#fff', padding: '6px 14px',
            borderRadius: 4, fontSize: 12, pointerEvents: 'none', zIndex: 10,
            whiteSpace: 'nowrap',
          }}
        >
          {customLosStart
            ? 'Click map or repeater to set end point — Esc to cancel'
            : 'Click map or repeater to set start point — Esc to cancel'}
        </div>
      )}

      {/* Plan repeater mode hint */}
      {showMapChrome && viewshedEnabled && planRepeaterMode && (
        <div
          style={{
            position: 'absolute', bottom: 40, left: '50%', transform: 'translateX(-50%)',
            background: 'rgba(0,0,0,0.75)', color: '#22d3ee', padding: '6px 14px',
            borderRadius: 4, fontSize: 12, pointerEvents: 'none', zIndex: 10,
            whiteSpace: 'nowrap',
          }}
        >
          {plannedRepeaters.length >= 5
            ? 'Max 5 repeaters placed — click a pin for details — Esc to cancel'
            : 'Click map to place a planned repeater — click a pin for details — Esc to cancel'}
        </div>
      )}

      {/* Computing coverage indicator */}
      {showMapChrome && viewshedEnabled && plannedRepeaters.some((r) => r.status === 'queued') && (
        <div
          style={{
            position: 'absolute', top: 10, right: 10, zIndex: 10,
            background: 'rgba(0,0,0,0.75)', color: '#22d3ee', padding: '4px 10px',
            borderRadius: 4, fontSize: 11, pointerEvents: 'none',
          }}
        >
          Computing planned coverage…
        </div>
      )}

      {selectedNodeId && popupNodeProps && <NodeDock
        nodeId={selectedNodeId} view={popupNodeProps} links={popupLinks} scope={publicScope}
        picking={customLosMode || (viewshedEnabled && planRepeaterMode)} onClose={() => onNodeSelectRef.current?.(null)}
        details={{ onFocusSamePrefix: handleFocusSamePrefix, samePrefixCount: popupSamePrefixCount,
          losActive: popupLosActive, losLoading: popupLosLoading, onToggleLos: handleToggleLos,
          rfCoverageEnabled, rfCoverageActive: !!popupNodeProps.props.public_key
            && selectedRfCoverageNodeKey?.toLowerCase() === popupNodeProps.props.public_key.toLowerCase(),
          rfCoverageState: getRfCoverageNodeState?.(popupNodeProps.props.public_key ?? '') ?? 'pending',
          onShowRfCoverage: publicKey => onShowRfCoverage?.(publicKey), onClearRfCoverage: () => onClearRfCoverage?.(),
          network, observer, privacyGeneration }}
      />}

      {legacy.portal}

      {/* Focus mode indicator */}
      {focusedPrefix && (
        <div
          style={{
            position: 'absolute', top: 10, left: '50%', transform: 'translateX(-50%)',
            background: 'rgba(0,0,0,0.75)', color: '#fff', padding: '4px 10px',
            borderRadius: 4, fontSize: 12, pointerEvents: 'none', zIndex: 10,
          }}
        >
          Showing {focusedPrefix}xx prefix nodes
        </div>
      )}
    </div>
  );
}
