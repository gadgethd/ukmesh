import { useEffect, useRef, useState } from 'react';
import * as maplibre from './maplibre.js';
import {
  basemapWatchdogDelay, createBasemapHealth, decideBasemapAction, isSuccessfulBasemapTile,
  noteFallback, noteRetryStarted, noteSourceData, noteStyleLoaded, noteTileError,
  refreshBasemapMetadataUrl, BASEMAP_VECTOR_SOURCE_ID, type BasemapPhase,
} from './basemapHealth.js';
import { loadFallbackCities } from './basemapFallback.js';
import { archiveBasemap, archiveFallback, archiveLabels } from './archiveBasemap.js';
import { MAP_INITIAL_LOAD_TIMEOUT_MS } from './mapConfig.js';
import 'maplibre-gl/dist/maplibre-gl.css';
import './embedded-map.css';
import './overlay-status.css';
import './basemap-labels.css';

type Props = {
  initialView: { lat: number; lon: number; zoom: number; minZoom?: number };
  scopeKey: string;
  featureLayers: readonly string[];
  emptyMessage?: string;
  onMapReady: (map: maplibre.Map | null) => void;
};

/** Data and selection belong to the page. Tile recovery must never reset either. */
export function EmbeddedMap({ initialView, scopeKey, featureLayers, emptyMessage, onMapReady }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<maplibre.Map | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [fault, setFault] = useState<'failed' | 'no-webgl' | null>(null);
  const [overlay, setOverlay] = useState<'loading' | 'ready' | 'failed'>('loading');
  const [base, setBase] = useState<BasemapPhase>('loading');

  useEffect(() => {
    if (!container.current) return;
    let alive = true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let resizeFrame: number | undefined;
    let markers: (() => void) | undefined;
    // Keep the normal TileJSON cache key until an explicit or automatic retry.
    let revision = attempt === 0 ? 0 : Date.now();
    let health = noteStyleLoaded(createBasemapHealth(), Date.now());
    setBase('loading');
    setFault(null);
    let map: maplibre.Map;
    try {
      // Local dark style JSON lets us install features while the vector source loads.
      map = new maplibre.Map({ container: container.current, style: archiveBasemap(), fadeDuration: 0,
        center: [initialView.lon, initialView.lat], zoom: initialView.zoom, minZoom: initialView.minZoom ?? 6, maxPitch: 0,
        transformRequest: url => ({ url: revision ? refreshBasemapMetadataUrl(url, revision) : url }) });
    } catch (error) {
      // The constructor can fail after appending a canvas. A retry needs a clean host.
      container.current.replaceChildren();
      container.current.classList.remove('maplibregl-map');
      setFault(error instanceof Error && error.name === 'GPUInitializationError' ? 'no-webgl' : 'failed');
      return;
    }
    mapRef.current = map;
    const arm = () => {
      clearTimeout(timer);
      const delay = basemapWatchdogDelay(health, Date.now());
      if (delay !== null) timer = setTimeout(recover, delay);
    };
    function recover(metadataFailed = false) {
      if (!alive) return;
      const decision = decideBasemapAction(health, Date.now(), metadataFailed ? { timeoutMs: 0 } : {});
      if (decision === 'none') { arm(); return; }
      if (decision === 'retry') {
        health = noteRetryStarted(health, Date.now());
        revision = Date.now();
        setBase('retrying');
        map.setStyle(archiveBasemap(), { diff: false });
        arm();
      } else {
        health = noteFallback(health);
        clearTimeout(timer);
        setBase('fallback');
        map.setStyle(archiveFallback(), { diff: false });
        void loadFallbackCities().then(cities => {
          if (mapRef.current === map && health.phase === 'fallback') markers = archiveLabels(map, cities);
        }).catch(() => { /* Land and raster remain usable without city labels. */ });
      }
    }
    const styleLoaded = () => {
      if (!alive) return;
      onMapReady(map);
      health = noteStyleLoaded(health, Date.now());
      if (health.phase !== 'fallback' && !map.getSource(BASEMAP_VECTOR_SOURCE_ID)) {
        health = noteSourceData(health, BASEMAP_VECTOR_SOURCE_ID, true, Date.now());
        setBase('healthy');
      }
      arm();
    };
    const sourceData = (event: maplibre.MapSourceDataEvent) => {
      if (!isSuccessfulBasemapTile(event)) return;
      health = noteSourceData(health, event.sourceId, true, Date.now());
      if (health.phase === 'healthy') { clearTimeout(timer); setBase('healthy'); }
    };
    const sourceLoading = (event: maplibre.MapSourceDataEvent) => {
      if (event.sourceId === BASEMAP_VECTOR_SOURCE_ID && event.tile && health.phase === 'healthy') {
        health = noteStyleLoaded(health, Date.now());
        arm();
      }
    };
    const error = (event: maplibre.ErrorEvent & { sourceId?: string; tile?: unknown }) => {
      if (event.sourceId !== BASEMAP_VECTOR_SOURCE_ID) return;
      health = noteTileError(health, Date.now(), null);
      // TileJSON failure prevents any vector request. Individual tiles use a burst threshold.
      recover(!event.tile);
    };
    const contextLost = () => {
      clearTimeout(timer);
      setFault('failed');
    };
    const contextRestored = () => { setFault(null); arm(); };
    map.on('style.load', styleLoaded);
    map.on('sourcedata', sourceData);
    map.on('sourcedataloading', sourceLoading);
    map.on('error', error);
    map.on('webglcontextlost', contextLost);
    map.on('webglcontextrestored', contextRestored);
    const resize = new ResizeObserver(() => {
      if (resizeFrame !== undefined) cancelAnimationFrame(resizeFrame);
      resizeFrame = requestAnimationFrame(() => { resizeFrame = undefined; if (alive) map.resize(); });
    });
    resize.observe(container.current);
    arm();
    return () => {
      alive = false;
      mapRef.current = null;
      clearTimeout(timer);
      if (resizeFrame !== undefined) cancelAnimationFrame(resizeFrame);
      resize.disconnect();
      markers?.();
      onMapReady(null);
      map.off('style.load', styleLoaded);
      map.off('sourcedata', sourceData);
      map.off('sourcedataloading', sourceLoading);
      map.off('error', error);
      map.off('webglcontextlost', contextLost);
      map.off('webglcontextrestored', contextRestored);
      map.remove();
    };
  }, [initialView, scopeKey, attempt, onMapReady]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || emptyMessage) return;
    // Pickers use a DOM marker and have no data layer to wait for.
    if (!featureLayers.length) { setOverlay('ready'); return; }
    // MapLibre's idle/load wait for every source, including remote tiles. Only
    // inspect the local visible layers until their first queryable frame.
    setOverlay('loading');
    const deadline = setTimeout(() => setOverlay('failed'), MAP_INITIAL_LOAD_TIMEOUT_MS);
    const rendered = () => {
      if (!featureLayers.some(id => map.getLayer(id) && map.queryRenderedFeatures({ layers: [id] }).length > 0)) return;
      clearTimeout(deadline);
      map.off('render', rendered);
      setOverlay('ready');
    };
    map.on('render', rendered);
    return () => {
      clearTimeout(deadline);
      map.off('render', rendered);
    };
  }, [initialView, scopeKey, attempt, onMapReady, featureLayers, emptyMessage]);

  const state = fault ?? (emptyMessage ? 'empty' : overlay);
  const failed = state === 'failed' || state === 'no-webgl';
  const message = state === 'no-webgl' ? 'Map unavailable. WebGL is disabled or unsupported.'
    : failed ? 'The map could not load.'
    : state === 'empty' ? emptyMessage
    : state === 'loading' ? 'Loading map…'
    : base === 'loading' ? 'Loading basemap…'
    : base === 'retrying' ? 'Retrying basemap…'
    : base === 'fallback' ? 'Basic map' : null;
  return <div className="embedded-map" data-map-state={state} data-basemap-state={base}>
    <div className="embedded-map__canvas" ref={container} />
    {message && <div className="overlay-status" role={failed ? 'alert' : 'status'}>
      <span>{message}</span>
      {(failed || (state === 'ready' && base === 'fallback')) &&
        <button type="button" onClick={() => setAttempt(value => value + 1)}>{failed ? 'Retry map' : 'Retry basemap'}</button>}
    </div>}
  </div>;
}
