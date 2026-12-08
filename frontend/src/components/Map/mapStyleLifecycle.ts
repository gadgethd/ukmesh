import type * as maplibregl from './maplibre.js';
import { OPENFREEMAP_STYLE_DARK, OPENFREEMAP_STYLE_LIGHT, TERRAIN_DEM_SOURCE } from './mapConfig.js';
import { TERRAIN_CONFIG } from '../../config/terrain.js';
import {
  applyMapOverlayTheme,
  installMapSourcesAndLayers,
} from './mapSourceLayers.js';
import {
  BASEMAP_RETRY_TIMEOUT_MS,
  BASEMAP_SOURCE_LOAD_TIMEOUT_MS,
  BASEMAP_VECTOR_SOURCE_ID,
  createBasemapHealth,
  decideBasemapAction,
  isSuccessfulBasemapTile,
  noteFallback,
  noteRetryStarted,
  noteSourceData,
  noteStyleLoaded,
  basemapWatchdogDelay,
  noteTileError,
  refreshBasemapMetadataUrl,
  type BasemapPhase,
} from './basemapHealth.js';
import { buildFallbackStyle, FALLBACK_RASTER_SOURCE_ID, installFallbackMarkers, loadFallbackCities } from './basemapFallback.js';
import { applyBasemapLabelTheme, installUkPlaceLabels } from './basemapLabels.js';

// Keep a live DEM source across basemap changes. Removing it while a worker
// initializes can strand MapLibre 6.11's in-flight DEM actor. A fresh vector
// metadata URL still forces the failed basemap source to be replaced.
export function setBasemapStyle(map: maplibregl.Map, style: string | maplibregl.StyleSpecification, revision: number): void {
  // An initial style that never loaded cannot be a diff/transform base.
  // MapLibre queues transforms until style.load, which would strand fallback.
  if (!map.getStyle()) {
    map.setStyle(style, { diff: false });
    return;
  }
  map.setStyle(style, {
    diff: true,
    transformStyle: (previous, next) => {
      const sources = { ...next.sources };
      const basemap = sources[BASEMAP_VECTOR_SOURCE_ID];
      if (basemap?.type === 'vector' && basemap.url) {
        sources[BASEMAP_VECTOR_SOURCE_ID] = { ...basemap, url: refreshBasemapMetadataUrl(basemap.url, revision) };
      }
      const terrain = previous?.sources['terrain-dem'];
      const layers = [...next.layers];
      if (terrain?.type === 'raster-dem') {
        sources['terrain-dem'] = terrain;
        const hillshade = previous?.layers.find(layer => layer.id === 'hillshade');
        if (hillshade && !layers.some(layer => layer.id === hillshade.id)) {
          const firstSymbol = layers.findIndex(layer => layer.type === 'symbol');
          layers.splice(firstSymbol < 0 ? layers.length : firstSymbol, 0, hillshade);
        }
      }
      return { ...next, sources, layers, ...(terrain ? { terrain: previous?.terrain } : {}) };
    },
  });
}

export function restoreMapTerrain(map: maplibregl.Map, animatePitch: boolean): void {
    try {
      if (!map.getSource('terrain-dem')) {
        map.addSource('terrain-dem', TERRAIN_DEM_SOURCE);
        const src = map.getSource('terrain-dem') as maplibregl.RasterDEMTileSource | undefined;
        src?.on('error', (e: maplibregl.ErrorEvent) => console.error('[terrain] source error:', e));
      }
      if (!map.getLayer('hillshade')) {
        const hillshadeLayer = {
          id: 'hillshade', type: 'hillshade' as const, source: 'terrain-dem', minzoom: 7,
          paint: {
            'hillshade-exaggeration': 0.7,
            'hillshade-shadow-color': '#000000',
            'hillshade-highlight-color': '#ffffff',
            'hillshade-illumination-anchor': 'viewport' as const,
          },
        };
        if (map.getLayer('node-dots')) map.addLayer(hillshadeLayer, 'node-dots');
        else map.addLayer(hillshadeLayer);
      }
      map.setSky({ 'atmosphere-blend': 0.5 });
      map.setMaxPitch(85);
      map.setTerrain(TERRAIN_CONFIG);
      if (animatePitch) map.easeTo({ pitch: 45, duration: 600 });
    } catch (err) {
      console.error('[terrain] restore failed:', err);
    }
}

type Ref<T> = { current: T };

export function reattachMapStyle(map: maplibregl.Map, options: {
  showLinks: boolean; light: boolean; fallback: boolean; showTerrain: boolean;
  animateTerrain: boolean; selectedNodeId: string | null;
  allowsRemoteLabels: () => boolean;
  resetLiveSources: () => void; restorePlanningLayers: () => void;
}): void {
  const theme = options.light ? 'light' : 'dark';
  installMapSourcesAndLayers(map, { showLinks: options.showLinks, mapLight: options.light });
  applyMapOverlayTheme(map, theme);
  if (!options.fallback) {
    applyBasemapLabelTheme(map, theme);
    void installUkPlaceLabels(map, theme, options.allowsRemoteLabels);
  }
  options.resetLiveSources();
  options.restorePlanningLayers();
  const filter: maplibregl.FilterSpecification = ['==', ['get', 'node_id'], options.selectedNodeId ?? '__none__'];
  for (const layer of ['node-dots-selected-halo', 'node-dots-selected']) {
    if (map.getLayer(layer)) map.setFilter(layer, filter);
  }
  if (options.showTerrain) restoreMapTerrain(map, options.animateTerrain);
}

export function bindBasemapRecovery(map: maplibregl.Map, context: {
  isCurrent: () => boolean;
  mapLightRef: Ref<boolean>;
  styleUrlRef: Ref<string>;
  mapLoadedRef: Ref<boolean>;
  hasLoadedStyleRef: Ref<boolean>;
  basemapModeRef: Ref<'remote' | 'fallback'>;
  basemapNonceRef: Ref<number>;
  basemapPhaseRef: Ref<BasemapPhase>;
  setBasemapPhase: (phase: BasemapPhase) => void;
  watchLoading: () => void;
  rehydrateMapStyle: (map: maplibregl.Map, animateTerrain?: boolean) => void;
  installInteractionHandlers: () => void;
  notifyMapReady: () => void;
}) {
  const { isCurrent, mapLightRef, styleUrlRef, mapLoadedRef, hasLoadedStyleRef,
    basemapModeRef, basemapNonceRef, basemapPhaseRef, setBasemapPhase, watchLoading,
    rehydrateMapStyle, installInteractionHandlers, notifyMapReady } = context;

  let fallbackRasterLoaded = false;
  let fallbackMarkersCleanup: (() => void) | null = null;
  let disposed = false;

  let health = createBasemapHealth();
  let watchdog: number | null = null;
  const loggedBasemapErrors = new Set<string>();
  const clearBasemapWatchdog = () => {
    if (watchdog !== null) window.clearTimeout(watchdog);
    watchdog = null;
  };
  const current = () => !disposed && isCurrent();

  const publishBasemapPhase = (phase: BasemapPhase) => {
    if (basemapPhaseRef.current === phase) return;
    basemapPhaseRef.current = phase;
    setBasemapPhase(phase);
  };

  const remoteStyleUrl = () => (
    mapLightRef.current ? OPENFREEMAP_STYLE_LIGHT : OPENFREEMAP_STYLE_DARK
  );
  /** Fetch a style past any cached copy so a poisoned style cannot win twice. */
  const styleWithNonce = (url: string) => (
    `${url}${url.includes('?') ? '&' : '?'}v=${basemapNonceRef.current}`
  );

  const refreshFallbackMarkers = () => {
    fallbackMarkersCleanup?.();
    fallbackMarkersCleanup = null;
    void loadFallbackCities()
      .then((cities) => {
        if (!current() || basemapModeRef.current !== 'fallback' || fallbackRasterLoaded) return;
        fallbackMarkersCleanup = installFallbackMarkers(map, cities);
      })
      .catch(() => {
        // The outline still renders without labels.
      });
  };

  function applyFallbackBasemap(reason: string) {
    if (basemapModeRef.current === 'fallback') return;
    basemapModeRef.current = 'fallback';
    health = noteFallback(health, reason);
    publishBasemapPhase('fallback');
    clearBasemapWatchdog();
    console.warn('[basemap] using bundled fallback:', reason);
    try {
      setBasemapStyle(map, buildFallbackStyle(mapLightRef.current ? 'light' : 'dark'), basemapNonceRef.current);
    } catch (error) {
      console.error('[basemap] fallback style failed:', error);
    }
  }

  function armBasemapWatchdog(timeoutMs: number) {
    clearBasemapWatchdog();
    watchdog = window.setTimeout(() => {
      watchdog = null;
      if (!current()) return;
      if (basemapModeRef.current === 'fallback') return;
      if (basemapPhaseRef.current === 'healthy') return;
      recoverBasemap(`no basemap source data within ${timeoutMs}ms`);
    }, timeoutMs);
  }

  function recoverBasemap(reason: string) {
    const decision = decideBasemapAction(health, Date.now());
    if (decision === 'none') {
      // A timer can fire just before the attempt's deadline.
      const remaining = basemapWatchdogDelay(health, Date.now());
      if (remaining !== null) armBasemapWatchdog(remaining);
      return;
    }
    if (decision === 'fallback') {
      applyFallbackBasemap(reason);
      return;
    }
    health = noteRetryStarted(health, Date.now());
    basemapNonceRef.current += 1;
    publishBasemapPhase('retrying');
    console.warn('[basemap] retrying with cache-busted style:', reason);
    try {
      mapLoadedRef.current = false;
      setBasemapStyle(map, styleWithNonce(remoteStyleUrl()), basemapNonceRef.current);
    } catch {
      applyFallbackBasemap(reason);
      return;
    }
    armBasemapWatchdog(BASEMAP_RETRY_TIMEOUT_MS);
  }

  // Manual retry from the map chip: fresh cache-busted attempt, fall back
  // again if it still cannot produce source data.
  const retry = () => {
    if (!current()) return;
    basemapModeRef.current = 'remote';
    fallbackMarkersCleanup?.();
    fallbackMarkersCleanup = null;
    basemapNonceRef.current += 1;
    const now = Date.now();
    health = noteRetryStarted(createBasemapHealth(), now);
    publishBasemapPhase('retrying');
    try {
      styleUrlRef.current = remoteStyleUrl();
      mapLoadedRef.current = false;
      setBasemapStyle(map, styleWithNonce(remoteStyleUrl()), basemapNonceRef.current);
    } catch {
      applyFallbackBasemap('manual retry failed');
      return;
    }
    armBasemapWatchdog(BASEMAP_RETRY_TIMEOUT_MS);
  };

  const handleSourceData = (rawEvent: unknown) => {
    const event = rawEvent as { sourceId?: string; tile?: { state?: string } };
    if (basemapModeRef.current === 'fallback') {
      if (event.sourceId === FALLBACK_RASTER_SOURCE_ID && event.tile?.state === 'loaded') {
        fallbackRasterLoaded = true;
        fallbackMarkersCleanup?.();
        fallbackMarkersCleanup = null;
      }
      return;
    }
    if (!isSuccessfulBasemapTile(event)) return;
    health = noteSourceData(
      health, BASEMAP_VECTOR_SOURCE_ID, true, Date.now(),
    );
    clearBasemapWatchdog();
    publishBasemapPhase('healthy');
  };

  const handleError = (event: maplibregl.ErrorEvent): boolean => {
    if (!current()) return false;
    const error = (event as unknown as { error?: Error }).error;
    const message = String(error?.message ?? error ?? 'map error');
    // Terrain DEM gaps are expected at the edge of the tile set and are not a
    // basemap failure (the telemetry noise filter already ignores them).
    if (message.includes('/terrain-tiles/')) return true;
    // Basemap failures are owned by the watchdog and the status chip; raising
    // the blocking modal as well would fight the automatic retry/fallback.
    const isBasemapFailure = /tile|style|sprite|glyph|worker|source|ajax|fetch|texture|webgl|context/i.test(message);
    if (isBasemapFailure && basemapModeRef.current !== 'fallback') {
      if (!loggedBasemapErrors.has(message) && loggedBasemapErrors.size < 20) {
        loggedBasemapErrors.add(message);
        console.warn('[basemap] error:', message);
      }
      health = noteTileError(health, Date.now(), message);
      if (decideBasemapAction(health, Date.now()) !== 'none') {
        recoverBasemap(message);
      }
      return true;
    }
    return false;
  };

  const handleStyleLoad = () => {
    // App-initiated style loads get a fresh blocking budget; a basemap retry
    // must not push the 15 s modal past the automatic fallback.
    if (basemapPhaseRef.current !== 'retrying') watchLoading();
    if (basemapModeRef.current === 'fallback') {
      fallbackRasterLoaded = false;
      mapLoadedRef.current = true;
      rehydrateMapStyle(map, false);
      installInteractionHandlers();
      refreshFallbackMarkers();
      notifyMapReady();
      return;
    }
    const targetStyle = remoteStyleUrl();
    if (styleUrlRef.current !== targetStyle) {
      styleUrlRef.current = targetStyle;
      mapLoadedRef.current = false;
      setBasemapStyle(map, styleWithNonce(targetStyle), basemapNonceRef.current);
      return;
    }
    rehydrateMapStyle(map, !hasLoadedStyleRef.current);
    hasLoadedStyleRef.current = true;
    installInteractionHandlers();
    notifyMapReady();

    health = noteStyleLoaded(health, Date.now());
    const basemapSource = map.getSource(BASEMAP_VECTOR_SOURCE_ID);
    if (!basemapSource) {
      // A style without the OpenFreeMap vector source (Regions/custom styles)
      // has no remote basemap to heal.
      publishBasemapPhase('healthy');
      clearBasemapWatchdog();
      return;
    }
    publishBasemapPhase(basemapPhaseRef.current === 'retrying' ? 'retrying' : 'loading');
    const remaining = basemapWatchdogDelay(health, Date.now());
    if (remaining !== null) armBasemapWatchdog(remaining);
  };

  const handleSourceLoading = (event: maplibregl.MapSourceDataEvent) => {
    if (event.sourceId !== BASEMAP_VECTOR_SOURCE_ID || !event.tile) return;
    if (health.phase !== 'healthy') return;
    // A new viewport needs new tiles, even after an earlier viewport worked.
    health = noteStyleLoaded(health, Date.now());
    publishBasemapPhase('loading');
    armBasemapWatchdog(BASEMAP_SOURCE_LOAD_TIMEOUT_MS);
  };

  function restartHealth() {
    if (!current()) return;
    health = noteStyleLoaded(createBasemapHealth(), Date.now());
    publishBasemapPhase('loading');
    armBasemapWatchdog(BASEMAP_SOURCE_LOAD_TIMEOUT_MS);
  }

  map.on('sourcedata', handleSourceData);
  map.on('sourcedataloading', handleSourceLoading);
  map.on('style.load', handleStyleLoad);
  restartHealth();
  return {
    handleError,
    retry,
    restartHealth,
    dispose() {
      if (disposed) return;
      disposed = true;
      map.off('sourcedata', handleSourceData);
      map.off('sourcedataloading', handleSourceLoading);
      map.off('style.load', handleStyleLoad);
      clearBasemapWatchdog();
      fallbackMarkersCleanup?.();
      basemapModeRef.current = 'remote';
      basemapPhaseRef.current = 'loading';
    },
  };
}
