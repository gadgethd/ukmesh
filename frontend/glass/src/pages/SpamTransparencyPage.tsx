import { SitePageHeader } from './shared/SitePageHeader.js';
import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import * as maplibregl from '../components/Map/maplibre.js';
import 'maplibre-gl/dist/maplibre-gl.css';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { MAP_STYLE } from '../components/Map/mapConfig.js';
import './spam-page.css';
import './analytics-panel.css';
import { reportSnapshot, type ReportSnapshot } from './incidentSnapshot.js';
import { SpamSimulation } from './SpamSimulation.js';
import { SpamArchive } from './HistoricalActivity.js';
import { Readouts, utcTime } from './AnalyticsPanel.js';
import { NavigationIcon } from './shared/SiteNavigation.js';
import { useWatchlist } from '../hooks/useWatchlist.js';
import { buildZonesGeoJSON, circlePolygon, groupSpamOrigins, type SpamOriginGroup } from '../features/spam/mapModel.js';

// ---------------------------------------------------------------------------
// Spam Watch — message-spam dashboard.
//
// Shows suspected spam clusters (repeated near-duplicate messages, rotating
// sender names) detected on the mesh. All data is pre-sanitized server-side:
// sender names are redacted, message samples are stripped of links/ids, and
// origins are coarse heat zones — never exact identities or locations.
// ---------------------------------------------------------------------------

import { isIncidentDetail, type IncidentDetail, type OriginLevel, type PublicIncident } from '../features/spam/payload.js';
import { ApiResponseError, fetchJson } from '../utils/api.js';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

import { timeAgo as relativeTime } from '../utils/time.js';

function timeAgo(ts: string | null): string {
  return relativeTime(ts, { empty: 'never' });
}

function fmtDateTime(ts: string): string {
  return new Date(ts).toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short' });
}

function confidenceClass(c: number): string {
  if (c >= 0.66) return 'sm-conf sm-conf--high';
  if (c >= 0.4) return 'sm-conf sm-conf--med';
  return 'sm-conf sm-conf--low';
}

function confidenceLabel(c: number): string {
  if (c >= 0.66) return 'High';
  if (c >= 0.4) return 'Medium';
  return 'Low';
}

function levelLabel(level: OriginLevel): string {
  switch (level) {
    case 'high': return 'High confidence';
    case 'medium': return 'Medium confidence';
    case 'low': return 'Low confidence';
    default: return 'Insufficient data';
  }
}

const EMPTY_FC: GeoJSON.FeatureCollection = { type: 'FeatureCollection', features: [] };

// On-brand zone colours (danger for active, amber for closed) — see design tokens.
const ZONE_ACTIVE = '#ff3860';
const ZONE_CLOSED = '#ffb300';

function fitOriginGroups(map: maplibregl.Map, groups: SpamOriginGroup[]): void {
  const bounds = new maplibregl.LngLatBounds();
  for (const { zone } of groups) {
    for (const [lon, lat] of circlePolygon(zone.lat, zone.lon, zone.radiusKm)) {
      bounds.extend([lon, lat]);
    }
  }
  map.fitBounds(bounds, { padding: 40, maxZoom: 8, duration: 0 });
}

// ---------------------------------------------------------------------------
// Per-incident origin map — the coarse confidence circle for one incident.
// Lazily mounted (only when the user opens it) and fitted to the zone.
// ---------------------------------------------------------------------------

function createOriginMap(options: maplibregl.MapOptions): maplibregl.Map | null {
  try {
    return new maplibregl.Map(options);
  } catch {
    // A browser or graphics policy can prevent creation of a WebGL context.
    return null;
  }
}

const OriginMiniMap = memo(function OriginMiniMap({
  zone,
  active,
}: {
  zone: { lat: number; lon: number; radiusKm: number };
  active: boolean;
}) {
  const el = useRef<HTMLDivElement | null>(null);
  const [mapUnavailable, setMapUnavailable] = useState(false);
  const mapRef = useRef<maplibregl.Map | null>(null);

  useEffect(() => {
    if (!el.current || mapRef.current) return;
    const ring = circlePolygon(zone.lat, zone.lon, zone.radiusKm);
    const lons = ring.map((p) => p[0]);
    const lats = ring.map((p) => p[1]);
    const bounds: maplibregl.LngLatBoundsLike = [
      [Math.min(...lons), Math.min(...lats)],
      [Math.max(...lons), Math.max(...lats)],
    ];
    const color = active ? ZONE_ACTIVE : ZONE_CLOSED;

    const map = createOriginMap({
      container: el.current,
      style: MAP_STYLE,
      bounds,
      fitBoundsOptions: { padding: 40, maxZoom: 10 },
    });
    setMapUnavailable(!map);
    if (!map) return;
    map.addControl(new maplibregl.NavigationControl({ showCompass: false }), 'top-right');
    map.on('load', () => {
      map.addSource('zone', {
        type: 'geojson',
        data: {
          type: 'Feature',
          properties: {},
          geometry: { type: 'Polygon', coordinates: [ring] },
        },
      });
      map.addLayer({ id: 'zone-fill', type: 'fill', source: 'zone', paint: { 'fill-color': color, 'fill-opacity': 0.2 } });
      map.addLayer({
        id: 'zone-outline',
        type: 'line',
        source: 'zone',
        paint: { 'line-color': color, 'line-width': 1.5, 'line-opacity': 0.85 },
      });
      map.addSource('center', {
        type: 'geojson',
        data: { type: 'Feature', properties: {}, geometry: { type: 'Point', coordinates: [zone.lon, zone.lat] } },
      });
      map.addLayer({
        id: 'zone-center',
        type: 'circle',
        source: 'center',
        paint: { 'circle-radius': 4, 'circle-color': color, 'circle-stroke-color': '#0a1628', 'circle-stroke-width': 1.5 },
      });
    });
    mapRef.current = map;
    return () => {
      map.remove();
      mapRef.current = null;
    };
  }, [zone.lat, zone.lon, zone.radiusKm, active]);

  return (
    <div className="sm-origin-map">
      <div ref={el} className="sm-origin-map__canvas" hidden={mapUnavailable} />
      {mapUnavailable && <p role="status">The origin map is unavailable on this device.</p>}
      <div className="sm-origin-map__note">
        Shaded area ≈ {zone.radiusKm} km confidence radius — broad estimate, not a precise location.
      </div>
    </div>
  );
});

// ---------------------------------------------------------------------------
// Incident card
// ---------------------------------------------------------------------------

const IncidentCard = memo(function IncidentCard({
  incident,
  mapOpen,
  onToggleMap,
}: {
  incident: PublicIncident;
  mapOpen: boolean;
  onToggleMap: () => void;
}) {
  const [expanded, setExpanded] = useState(false);
  const [detail, setDetail] = useState<IncidentDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const detailController = useRef<AbortController | null>(null);
  const watchlist = useWatchlist();

  useEffect(() => () => detailController.current?.abort(), []);

  const toggle = useCallback(() => {
    const next = !expanded;
    setExpanded(next);
    if (next && !detail && !loadingDetail) {
      detailController.current?.abort();
      const controller = new AbortController();
      detailController.current = controller;
      setLoadingDetail(true);
      fetchJson(`/api/spam/messages/incidents/${encodeURIComponent(incident.id)}`, {
        cache: 'no-store',
        signal: controller.signal,
      }, { maxBytes: 4 * 1024 * 1024, validate: isIncidentDetail })
        .then((d) => {
          if (!controller.signal.aborted) setDetail(d);
        })
        .catch(() => {
          if (!controller.signal.aborted) setDetail(null);
        })
        .finally(() => {
          if (!controller.signal.aborted) setLoadingDetail(false);
        });
    }
  }, [expanded, detail, loadingDetail, incident.id]);

  const o = incident.origin;

  return (
    <div
      id={`spam-incident-${incident.id}`}
      className={`sm-card ${incident.status === 'active' ? 'sm-card--active' : ''}`}
      tabIndex={-1}
    >
      <div className="sm-card__head">
        <div className="sm-card__title">
          <span className="sm-card__label">Suspected spam cluster</span>
          {incident.spamMarker && <span className="sm-tag sm-tag--marker">marker</span>}
          {incident.status === 'active' && <span className="sm-tag sm-tag--active">ongoing</span>}
        </div>
        <span className={confidenceClass(incident.confidence)} title="Detection confidence">
          {confidenceLabel(incident.confidence)} · {Math.round(incident.confidence * 100)}%
        </span>
        <button type="button" className="sm-watch" onClick={() => watchlist.toggle('spam_incident', incident.id, `Spam incident ${incident.id.slice(0, 8)}`)}>
          {watchlist.isWatched('spam_incident', incident.id) ? '★ Watching' : '☆ Watch'}
        </button>
      </div>

      <blockquote className="sm-sample">“{incident.sampleMessage}”</blockquote>

      <div className="sm-grid">
        <div><span className="sm-k">Messages</span><span className="sm-v">{incident.messageCount}</span></div>
        <div><span className="sm-k">Observers</span><span className="sm-v">{incident.observerCount}</span></div>
        <div><span className="sm-k">First seen</span><span className="sm-v" title={fmtDateTime(incident.firstSeen)}>{timeAgo(incident.firstSeen)}</span></div>
        <div><span className="sm-k">Last seen</span><span className="sm-v" title={fmtDateTime(incident.lastSeen)}>{timeAgo(incident.lastSeen)}</span></div>
        <div><span className="sm-k">Channels</span><span className="sm-v">{incident.channels.join(', ') || '—'}</span></div>
        <div><span className="sm-k">Name variants</span><span className="sm-v">{incident.usernameVariants}</span></div>
      </div>

      <div className="sm-origin">
        <button
          type="button"
          className="sm-origin__head sm-origin__toggle"
          onClick={() => o.zone && onToggleMap()}
          disabled={!o.zone}
          aria-expanded={mapOpen}
          title={o.zone ? 'Show the coarse origin area on a map' : 'No location estimate available'}
        >
          <span className="sm-k">Estimated origin</span>
          <span className={`sm-level sm-level--${o.level}`}>{levelLabel(o.level)}</span>
        </button>
        <div className="sm-origin__body">
          <strong>{o.region}</strong>
          {o.zone && <span className="sm-origin__radius"> · ≈ {o.zone.radiusKm} km area</span>}
          {o.level !== 'insufficient' && <span className="sm-origin__conf"> · {Math.round(o.confidence * 100)}% confidence</span>}
        </div>
        {o.reasons.length > 0 && <div className="sm-reasons">{o.reasons.join(' · ')}</div>}
        {o.zone && (
          <button type="button" className="sm-origin__maplink" onClick={onToggleMap}>
            {mapOpen ? '▾ Hide map' : '🗺 View area on map'}
          </button>
        )}
        {mapOpen && o.zone && <OriginMiniMap zone={o.zone} active={incident.status === 'active'} />}
      </div>

      {incident.similarUsernames.length > 0 && (
        <div className="sm-usernames">
          <span className="sm-k">Similar sender names</span>
          <div className="sm-chips">
            {incident.similarUsernames.map((u, idx) => <span key={idx} className="sm-chip">{u}</span>)}
          </div>
        </div>
      )}

      <button
        type="button"
        className="sm-expand"
        onClick={toggle}
        aria-expanded={expanded}
        aria-controls={`spam-incident-detail-${incident.id}`}
      >
        {expanded ? '▾ Hide details' : '▸ Why flagged & timeline'}
      </button>

      {expanded && (
        <div className="sm-detail" id={`spam-incident-detail-${incident.id}`}>
          <div className="sm-detail__reasons">
            <span className="sm-k">Detection factors</span>
            <ul>{incident.reasons.map((r, idx) => <li key={idx}>{r}</li>)}</ul>
          </div>
          {loadingDetail && <div className="sm-muted">Loading timeline…</div>}
          {detail && detail.timeline.length > 0 && (
            <div className="sm-timeline">
              <span className="sm-k">Timeline ({detail.timeline.length} transmissions)</span>
              <table>
                <thead>
                  <tr><th scope="col">Time</th><th scope="col">Channel</th><th scope="col">Observers</th><th scope="col">Min hops</th><th scope="col">Best SNR</th></tr>
                </thead>
                <tbody>
                  {detail.timeline.slice(0, 40).map((t, idx) => (
                    <tr key={idx}>
                      <td title={fmtDateTime(t.observedAt)}>{fmtDateTime(t.observedAt)}</td>
                      <td>{t.channel}</td>
                      <td>{t.observerCount}</td>
                      <td>{t.minHopCount ?? '—'}</td>
                      <td>{t.bestSnr != null ? `${t.bestSnr} dB` : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      )}
    </div>
  );
});

// The API caps this list at 200 incidents. Keeping expanded cards in normal
// document flow avoids the fixed-row virtualization overlap bug.
function IncidentList({
  incidents,
  openMapId,
  setOpenMapId,
}: {
  incidents: PublicIncident[];
  openMapId: string | null;
  setOpenMapId: (id: string | null) => void;
}) {
  return (
    <div className="sm-incident-list">
      {incidents.map((incident) => (
        <IncidentCard
          key={incident.id}
          incident={incident}
          mapOpen={openMapId === incident.id}
          onToggleMap={() => setOpenMapId(openMapId === incident.id ? null : incident.id)}
        />
      ))}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Page
// ---------------------------------------------------------------------------

export function SpamPage() {
  const { privacyGeneration } = useRuntimeFeatures();
  const [snapshot, setSnapshot] = useState<{ generation: number; reports: ReportSnapshot }>();
  const [refreshing, setRefreshing] = useState(true);
  const [cooldown, setCooldown] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [showLow, setShowLow] = useState(false);
  const current = snapshot && snapshot.generation === privacyGeneration
    ? snapshot.reports[showLow ? 'all' : 'standard'] : null;
  const status = current?.status;
  const incidents = current?.incidents;
  const [openMapId, setOpenMapId] = useState<string | null>(null);
  const [retryVersion, setRetryVersion] = useState(0);
  const requestedIncident = new URLSearchParams(window.location.search).get('incident')?.trim() ?? '';

  const mapEl = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<maplibregl.Map | null>(null);
  const mapReady = useRef(false);
  const zonesFitted = useRef(false);
  const zonesRef = useRef<SpamOriginGroup[]>([]);

  useEffect(() => {
    if (!requestedIncident || !incidents?.some((incident) => incident.id === requestedIncident)) return;
    const frame = window.requestAnimationFrame(() => {
      const card = document.getElementById(`spam-incident-${requestedIncident}`);
      card?.scrollIntoView({ behavior: 'smooth', block: 'center' });
      card?.focus({ preventScroll: true });
    });
    return () => window.cancelAnimationFrame(frame);
  }, [incidents, requestedIncident]);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    let unlock: ReturnType<typeof setTimeout>;
    setRefreshing(true);
    setError(null);
    setCooldown(false);
    if (privacyGeneration < 1) {
      setSnapshot(undefined);
      setError('Reports are unavailable while the network settings load.');
      setRefreshing(false);
      return;
    }
    // Defer once so a Strict Mode remount cannot double the expensive read.
    const start = setTimeout(async () => {
      let pause = 5000;
      try {
        const reports = await reportSnapshot(signal);
        if (!signal.aborted) setSnapshot({ generation: privacyGeneration, reports });
      } catch (reason) {
        if (signal.aborted) return;
        const limited = reason instanceof ApiResponseError && reason.status === 429;
        if (limited) pause = 60_000;
        setError(limited ? 'Reports are busy. Refresh will be available in a minute.' :
          'Could not update incident reports. Try again shortly.');
      } finally {
        if (!signal.aborted) {
          setRefreshing(false);
          setCooldown(true);
          unlock = setTimeout(() => setCooldown(false), pause);
        }
      }
    }, 0);
    return () => {
      clearTimeout(start);
      clearTimeout(unlock);
      controller.abort();
    };
  }, [retryVersion, privacyGeneration]);

  const active = useMemo(() => (incidents ?? []).filter((i) => i.status === 'active'), [incidents]);
  const historical = useMemo(() => (incidents ?? []).filter((i) => i.status === 'closed'), [incidents]);
  const zones = useMemo(() => groupSpamOrigins(incidents ?? []), [incidents]);
  const [mapUnavailable, setMapUnavailable] = useState(false);
  const hasZones = zones.length > 0;
  const mappedIncidentCount = zones.reduce((count, group) => count + group.incidentIds.length, 0);
  zonesRef.current = zones;

  // Initialise the coarse heat-zone map once.
  useEffect(() => {
    if (!hasZones || !mapEl.current || mapRef.current) return;
    const map = createOriginMap({
      container: mapEl.current,
      style: MAP_STYLE,
      center: [-2.5, 54.0],
      zoom: 4.6,
    });
    setMapUnavailable(!map);
    if (!map) return;
    map.addControl(new maplibregl.NavigationControl({ showCompass: false }), 'top-right');
    map.on('load', () => {
      map.addSource('zones', { type: 'geojson', data: EMPTY_FC });
      map.addLayer({
        id: 'zones-fill',
        type: 'fill',
        source: 'zones',
        filter: ['==', ['geometry-type'], 'Polygon'],
        paint: {
          'fill-color': ['case', ['get', 'active'], ZONE_ACTIVE, ZONE_CLOSED],
          'fill-opacity': 0.16,
        },
      });
      map.addLayer({
        id: 'zones-outline',
        type: 'line',
        source: 'zones',
        filter: ['==', ['geometry-type'], 'Polygon'],
        paint: {
          'line-color': ['case', ['get', 'active'], ZONE_ACTIVE, ZONE_CLOSED],
          'line-width': 1.5,
          'line-opacity': 0.75,
        },
      });
      map.addLayer({
        id: 'zones-count',
        type: 'symbol',
        source: 'zones',
        filter: ['==', ['geometry-type'], 'Point'],
        layout: {
          'text-field': ['concat', ['to-string', ['get', 'incidentCount']], ' incident', ['case', ['==', ['get', 'incidentCount'], 1], '', 's']],
          'text-size': 12,
          'text-font': ['Noto Sans Regular'],
          'text-padding': 8,
        },
        paint: {
          'text-color': '#f0f6ff',
          'text-halo-color': '#0a1628',
          'text-halo-width': 2,
        },
      });
      mapReady.current = true;
      const src = map.getSource('zones') as maplibregl.GeoJSONSource | undefined;
      src?.setData(buildZonesGeoJSON(zonesRef.current));
      if (zonesRef.current.length > 0 && !zonesFitted.current) {
        fitOriginGroups(map, zonesRef.current);
        zonesFitted.current = true;
      }
    });
    mapRef.current = map;
    return () => {
      map.remove();
      mapRef.current = null;
      mapReady.current = false;
      zonesFitted.current = false;
    };
  }, [hasZones]);

  // Push zone updates to the map.
  useEffect(() => {
    if (!mapRef.current || !mapReady.current) return;
    const src = mapRef.current.getSource('zones') as maplibregl.GeoJSONSource | undefined;
    src?.setData(buildZonesGeoJSON(zones));
    if (zones.length > 0 && !zonesFitted.current) {
      fitOriginGroups(mapRef.current, zones);
      zonesFitted.current = true;
    }
  }, [zones]);

  const [view, setView] = useState('all');
  const [query, setQuery] = useState('');
  const term=query.trim().toLowerCase();
  const results=(incidents??[]).filter(incident=>
    (view==='all'||incident.status===view) &&
    [incident.origin.region,...incident.channels].some(field=>field.toLowerCase().includes(term))
  );
  return (
    <div className="site-content mesh-width sm-page analysis-view">
      <SitePageHeader title="Spam Watch" subtitle="Analysis" />
      <header className="analysis-head">
        <div><h2>Incident reports</h2><p>Repeated messages and changing sender names on public channels.</p></div>
        <button type="button" className="site-btn site-btn--ghost" disabled={refreshing || cooldown || privacyGeneration < 1} onClick={()=>setRetryVersion(v=>v+1)}>
          {refreshing && current ? 'Refreshing…' : error ? 'Retry' : 'Refresh'}
        </button>
      </header>
      {error && <div className="sm-error" role="alert">{error}</div>}
      {!incidents && !error && <div className="reports-pending">
        <LoadingIndicator label="Loading incident reports…" variant="block"/>
      </div>}
      {status && <>
        <div className="analysis-status" data-alert={status.ongoing} role="status">
          <NavigationIcon name="shield"/>
          <div><strong>{status.ongoing?status.activeIncidents+' ongoing incident'+(status.activeIncidents===1?'':'s'):'No ongoing spam detected'}</strong>
            <p>{status.lastIncidentAt?'Last activity '+utcTime(status.lastIncidentAt):'No previous activity for this confidence level.'}</p>
          </div>
          <time dateTime={status.updatedAt}>Checked {utcTime(status.updatedAt)}</time>
        </div>
      </>}
      <div className="analysis-body">
      {status && <Readouts values={[
          ['Tracked incidents',status.totalIncidents],['Ongoing',status.activeIncidents],
          ['Flagged messages · 24h',status.messagesLast24h],['Closed',Math.max(0,status.totalIncidents-status.activeIncidents)],
        ]}/>}
      <div className="analysis-filter">
        <label className="analysis-check"><input type="checkbox" checked={showLow} onChange={e=>{setShowLow(e.target.checked); setOpenMapId(null)}}/>Include lower confidence</label>
        <span>{showLow?'All confidence levels':'50% confidence and above'}</span>
      </div>
      {incidents && incidents.length>0 && <div className="analysis-split">
        <section className="analysis-panel">
          <div className="analysis-head">
            <h3>Incident log</h3>
          </div>
          <div className="analysis-controls">
            <input type="search" placeholder="Find a channel or region" aria-label="Channel or region" value={query} onChange={e=>setQuery(e.target.value)}/>
            <select aria-label="Incident status" value={view} onChange={e=>setView(e.target.value)}>
              <option value="all">All statuses</option><option value="active">Ongoing{incidents ? ` (${active.length})` : ''}</option><option value="closed">Closed{incidents ? ` (${historical.length})` : ''}</option>
            </select>
          </div>
          {incidents && (results.length
            ? <><p className="analysis-note">{results.length} of {incidents.length} recent reports</p>
              <IncidentList incidents={results} openMapId={openMapId} setOpenMapId={setOpenMapId}/></>
            : <div className="analysis-quiet" role="status">
              <NavigationIcon name="search"/>
              <strong>{term||view!=='all'?'No matching incidents':'No reports at this confidence level'}</strong>
              {term||view!=='all'?<button className="site-btn" onClick={()=>{setQuery('');setView('all')}}>Clear filters</button>:
                <p>{showLow?'No clusters have been reported, including lower-confidence matches.':'Include lower confidence to review weaker matches. These can include ordinary conversations.'}</p>}
            </div>)}
        </section>
        <section className="analysis-panel">
          <h3>Reading a report</h3>
          <ul className="analysis-guide">
            <li><NavigationIcon name="chat"/><div><b>Message patterns</b><p>Reports group similar messages, repeated links and rotating sender names.</p></div></li>
            <li><NavigationIcon name="signal"/><div><b>Confidence</b><p>Higher scores indicate a closer match to spam patterns. They do not establish who sent a message.</p></div></li>
            <li><NavigationIcon name="map"/><div><b>Estimated origins</b><p>Signal strength and hop counts suggest a broad area. Reports omit exact locations and sender identities.</p></div></li>
          </ul>
        </section>
      </div>}
      </div>
      {hasZones && <section className="analysis-panel" aria-label="Coarse incident origin map">
        <h3>Estimated source areas</h3>
        <p>{mappedIncidentCount} reports across {zones.length} areas at this confidence level. Red marks an ongoing incident.</p>
        <div ref={mapEl} className="sm-map" hidden={mapUnavailable}/>
        {mapUnavailable && <p role="status">The origin map is unavailable on this device. See the reports above.</p>}
      </section>}
      <SpamSimulation showLow={showLow}/>
      {(incidents?.length===0 || (error && !incidents)) && <SpamArchive/>}
    </div>
  );
}
