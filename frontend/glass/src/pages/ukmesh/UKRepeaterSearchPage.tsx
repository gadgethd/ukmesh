import { windMph } from '../../utils/ukUnits.js';
import { loadCompleteNodeSnapshot } from './publicSnapshot.js';
import { RecordBrowser } from './RecordBrowser.js';
import { matchRecords } from './publicDirectory.js';
import { SiteConditionsReadings } from './Readings.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';
import '../../styles/repeater.css';
import React, { useState, useEffect, useMemo, useRef } from 'react';
import { Link, useSearchParams } from 'react-router';
import { LoadingIndicator } from '../../components/LoadingIndicator.js';
import { getCurrentSite } from '../../config/site.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { useNodeLookup } from '../../hooks/useNodeNameSearch.js';
import { useRepeaterReturn } from './useRepeaterReturn.js';
import { fetchJson, withScopeParams } from '../../utils/api.js';
import { ScopedCache } from '../../utils/scopedCache.js';
import { scopeKey } from '../../utils/scope.js';
import { ComboBox, Input, Label, ListBox, ListBoxItem, Popover } from 'react-aria-components';
import { ConfirmedNeighbours, type NodeLink } from '../../components/ConfirmedNeighbours.js';
import { timeAgo } from '../../utils/time.js';
import { isPublicRepeater } from './publicRepeater.js';
import { liveMapLink, nearestRepeaters } from '../../utils/exploreLinks.js';
import type { MeshNode } from '../../types/domain.js';
import { describeSignalHealth, formatHops, SIGNAL_BAND_LABEL, summarizeLinks, summarizeSignalHealth } from './repeaterSignalHealth.js';
import { loadSiteConditions, weatherSourceTime, type SiteConditions } from './siteConditions.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';

interface PacketHistory {
  time: string;
  packet_hash: string;
  src_node_id: string;
  topic: string;
  packet_type: number;
  hop_count: number;
  rssi: number;
  snr: number;
}

type Tile = [label: string, value: string];

function mapTarget(site: ReturnType<typeof getCurrentSite>, { node_id: id, lat, lon }: MeshNode) {
  if (!site.embeddedTools) return liveMapLink(site.mapHomeUrl, { node: { id } });
  const view = new URL(liveMapLink(site.mapHomeUrl, { node: { id, lat, lon } }));
  return '/live-map#' + view.search;
}

function num(value: number | null, unit: string, digits = 0): string {
  return value === null ? 'N/A' : `${value.toFixed(digits)}${unit}`;
}

function TileGrid({ tiles }: { tiles: Tile[] }) {
  return (
    <div className="repeater-details-card__grid">
      {tiles.map(([label, value]) => (
        <div className="repeater-details-card__field" key={label}>
          <span className="repeater-details-card__label">{label}</span>
          <span className="repeater-details-card__value">{value}</span>
        </div>
      ))}
    </div>
  );
}

interface AdvertPacket {
  time: string;
  packet_hash: string;
}

interface NodeStatusLatest {
  radio: string | null;
}

interface TopAdvertNode {
  node_id: string;
  name?: string;
  iata?: string;
  role?: number;
  lat?: number;
  lon?: number;
  last_seen: string;
  is_online: boolean;
  advert_count?: number;
  adverts_in_window: number;
  last_advert_at: string;
}

const NODE_DETAIL_TTL_MS = 5 * 60_000;
function detailCache<Row>(name: string, limitMiB: number) {
  return new ScopedCache<Row[]>({
    name, ttlMs: NODE_DETAIL_TTL_MS, maxEntries: 128, maxBytes: limitMiB * 1024 * 1024, maxInflight: 4,
  });
}

const neighbourCache = detailCache<NodeLink>('repeater-neighbours', 3);
const historyCache = detailCache<PacketHistory>('repeater-packet-history', 6);
const advertCache = detailCache<AdvertPacket>('repeater-advert-history', 3);
const radioCache = detailCache<NodeStatusLatest>('repeater-radio-status', 1);

function formatRadio(radio: unknown): string | null {
  if (typeof radio !== 'string' || !radio.trim()) return null;
  const parts = radio.split(',').map(part => part.trim());
  if (parts.length !== 4 || !parts.every(part => /^\d+(\.\d+)?$/.test(part))) return radio;
  return `${parts[0]} MHz · ${parts[1]} kHz · SF${parts[2]} · CR${parts[3]}`;
}

function useRepeaterDetail<Row>(path: string | undefined, scope: string, cache: ScopedCache<Row[]>, maxMiB: number) {
  const [attempt, setAttempt] = useState(0);
  const [result, setResult] = useState<{ key: string; rows: Row[] | null }>();
  const key = JSON.stringify([scope, path, attempt]);
  useEffect(() => {
    cache.activateScope(scope);
    if (!path) return;
    const controller = new AbortController();
    void cache.getOrLoad(scope, path, signal => fetchJson<Row[]>(
      path, { signal, cache: 'no-store' },
      { timeoutMs: 8_000, maxBytes: maxMiB * 1024 * 1024, validate: Array.isArray },
    ), controller.signal).then(rows => {
      if (!controller.signal.aborted) setResult({ key, rows });
    }).catch(() => {
      if (!controller.signal.aborted) setResult({ key, rows: null });
    });
    return () => controller.abort();
  }, [cache, key, maxMiB, path, scope]);
  return { rows: result?.key === key ? result.rows : undefined, retry: () => setAttempt(value => value + 1) };
}

function predictNextAdvert<T extends { time: string; packet_hash: string }>(packets: T[]): { nextAdvert: Date; avgInterval: number; samples: number } | null {
  if (packets.length < 2) return null;

  const sorted = [...packets].sort((a, b) => new Date(a.time).getTime() - new Date(b.time).getTime());

  // First deduplicate by packet_hash (same advert received by different nodes)
  const byHash = new Map<string, T>();
  for (const pkt of sorted) {
    if (!byHash.has(pkt.packet_hash)) {
      byHash.set(pkt.packet_hash, pkt);
    }
  }
  let unique = Array.from(byHash.values()).sort((a, b) =>
    new Date(a.time).getTime() - new Date(b.time).getTime()
  );

  // Filter out packets that are within 30 seconds of each other
  // (these are duplicates from different observers receiving the same packet)
  const MIN_INTERVAL = 30;
  const filtered: T[] = [];
  for (const pkt of unique) {
    if (filtered.length === 0) {
      filtered.push(pkt);
    } else {
      const lastTime = new Date(filtered[filtered.length - 1].time).getTime();
      const thisTime = new Date(pkt.time).getTime();
      if ((thisTime - lastTime) / 1000 >= MIN_INTERVAL) {
        filtered.push(pkt);
      }
    }
  }
  unique = filtered;

  if (unique.length < 2) return null;

  // Take last 10 unique packets
  const recent = unique.slice(-10);

  const intervals: number[] = [];
  for (let i = 1; i < recent.length; i++) {
    const prev = new Date(recent[i - 1].time).getTime();
    const curr = new Date(recent[i].time).getTime();
    const interval = (curr - prev) / 1000; // convert to seconds
    if (interval > 0 && interval < 259200) { // ignore invalid intervals (> 3 days)
      intervals.push(interval);
    }
  }

  if (intervals.length < 1) return null;

  // Filter out outliers - only use intervals within 50% of median
  // This captures the recent consistent pattern and excludes old outlier intervals
  const sortedIntervals = [...intervals].sort((a, b) => a - b);
  const medianIdx = Math.floor(sortedIntervals.length / 2);
  const median = sortedIntervals.length % 2 === 0
    ? (sortedIntervals[medianIdx - 1] + sortedIntervals[medianIdx]) / 2
    : sortedIntervals[medianIdx];

  const filteredIntervals = intervals.filter(i =>
    i >= median * 0.5 && i <= median * 1.5
  );

  // Use filtered intervals if we have enough, otherwise fall back to all intervals
  const intervalsToUse = filteredIntervals.length >= 2 ? filteredIntervals : intervals;

  const avgInterval = intervalsToUse.reduce((a, b) => a + b, 0) / intervalsToUse.length;
  const lastPacketTime = new Date(recent[recent.length - 1].time).getTime();
  const nextAdvert = new Date(lastPacketTime + avgInterval * 1000);

  return { nextAdvert, avgInterval, samples: intervals.length };
}

function formatInterval(seconds: number): string {
  if (seconds < 60) return `${Math.round(seconds)}s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m`;
  return `${Math.round(seconds / 3600)}h`;
}

function formatTimeUntil(date: Date): string {
  const secs = Math.floor((date.getTime() - Date.now()) / 1000);
  if (secs <= 0) return 'now';
  if (secs < 60) return `${secs}s`;
  if (secs < 3600) return `${Math.floor(secs / 60)}m`;
  return `${Math.floor(secs / 3600)}h ${Math.floor((secs % 3600) / 60)}m`;
}

export const UKRepeaterSearchPage: React.FC = () => {
  const [params] = useSearchParams();
  if (!params.size || params.has('record')) return <RecordBrowser />;
  return <Directory />;
};
type RepeaterOption = {id: string; name: string; meta: string; record: number | null};

const Directory: React.FC = () => {
  const site = getCurrentSite();
  const runtimeFeatures = useRuntimeFeatures();
  const network = site.networkFilter ?? site.network;
  const observer = site.observerId;
  const publicScope = { network, observer, privacyGeneration: runtimeFeatures.privacyGeneration };
  const detailScopeKey = scopeKey(publicScope);
  const [params, setParams] = useSearchParams();
  const { key, navigation, restored, remember } = useRepeaterReturn('directory', publicScope);
  const urlQuery = (params.get('q') ?? '').slice(0, 160);
  const [searchQuery, setSearchQuery] = useState(restored?.query ?? urlQuery);
  const requested = params.getAll('node');
  const nodeKey = requested.length === 1 && /^[a-f0-9]{64}$/i.test(requested[0] ?? '') ? requested[0] : undefined;
  const [searchAttempt, setSearchAttempt] = useState(0);
  const canSearch = searchQuery.trim().length >= 2;
  const lookup = useNodeLookup(canSearch ? searchQuery : '', publicScope, searchAttempt, 'header');
  const searchInput = useRef<HTMLInputElement>(null);
  const [indexAttempt, setIndexAttempt] = useState(0);
  const [index, setIndex] = useState<{ key: string; attempt: number; nodes: MeshNode[] | null }>();
  const currentIndex = index?.key === detailScopeKey && index.attempt === indexAttempt ? index.nodes : undefined;
  const [top, setTop] = useState<{ key: string; rows: TopAdvertNode[] }>();
  const topAdverts = top?.key === detailScopeKey ? top.rows : [];
  const [copiedKey, setCopiedKey] = useState<string>();
  const [copyFailed, setCopyFailed] = useState<string>();
  const detailHeading = useRef<HTMLHeadingElement>(null);
  const pendingFocus = useRef<string | undefined>(undefined);
  const locationRequest = useRef(0);
  const [nearby, setNearby] = useState<{ key: string; status: string; coords?: { latitude: number; longitude: number } }>();
  const currentNearby = nearby?.key === detailScopeKey ? nearby : undefined;

  const needsNearbyIndex = Boolean(currentNearby?.coords);

  useEffect(() => {
    if (params.has('q')) {
      // Read old bookmarks once, then remove free text from the address bar.
      const clean = new URLSearchParams(params);
      clean.delete('q');
      if (!clean.size) clean.set('directory', '1');
      setParams(clean, { replace: true });
      setSearchQuery(urlQuery);
    }
    if (navigation !== 'POP') return;
    pendingFocus.current = undefined;
    const query = restored?.query ?? urlQuery;
    setSearchQuery(query);
    if (nodeKey) searchInput.current?.blur();
    else if (query) searchInput.current?.focus({ preventScroll: true });
  }, [key, navigation, restored, params, setParams, urlQuery, nodeKey]);

  useEffect(() => {
    if (!needsNearbyIndex || currentIndex !== undefined || runtimeFeatures.privacyGeneration < 1) return;
    const controller = new AbortController();
    loadCompleteNodeSnapshot(controller.signal, network, observer).then(nodes => {
      if (!controller.signal.aborted) setIndex({ key: detailScopeKey, attempt: indexAttempt, nodes });
    }).catch(() => {
      if (!controller.signal.aborted) setIndex({ key: detailScopeKey, attempt: indexAttempt, nodes: null });
    });
    return () => controller.abort();
  }, [detailScopeKey, network, observer, runtimeFeatures.privacyGeneration, indexAttempt, needsNearbyIndex, currentIndex]);

  useEffect(() => {
    if (runtimeFeatures.privacyGeneration < 1) return;
    const controller = new AbortController();
    void fetchJson<TopAdvertNode[]>(
      withScopeParams('/api/nodes/top-adverts?hours=24&limit=10', { network, observer }),
      { signal: controller.signal, cache: 'default' },
      { timeoutMs: 10_000, maxBytes: 2 * 1024 * 1024, validate: Array.isArray },
    ).then(rows => {
      if (!controller.signal.aborted) setTop({ key: detailScopeKey, rows });
    }).catch(() => {
      if (!controller.signal.aborted) setTop({ key: detailScopeKey, rows: [] });
    });
    return () => controller.abort();
  }, [detailScopeKey, network, observer, runtimeFeatures.privacyGeneration]);

  useEffect(() => () => { locationRequest.current += 1; }, [detailScopeKey]);

  const matchesNode = (node: MeshNode) => node.node_id.toLowerCase() === nodeKey?.toLowerCase() && isPublicRepeater(node);
  const visibleNode = nodeKey ? lookup.nodes.find(matchesNode) ?? currentIndex?.find(matchesNode) : undefined;
  const directLookup = useNodeLookup(visibleNode ? '' : nodeKey ?? '', publicScope, indexAttempt);
  const selectedNode = visibleNode ?? directLookup.nodes.find(matchesNode);
  const selectedId = selectedNode?.node_id;
  useEffect(() => {
    if (!selectedId || selectedId !== pendingFocus.current) return;
    detailHeading.current?.focus();
    pendingFocus.current = undefined;
  }, [selectedId]);
  const nodePath = selectedNode && '/api/nodes/' + encodeURIComponent(selectedNode.node_id);
  const requestScope = { network, observer };
  const neighbours = useRepeaterDetail(nodePath && withScopeParams(nodePath + '/links', requestScope), detailScopeKey, neighbourCache, 2);
  const packetHistory = useRepeaterDetail(nodePath && withScopeParams(nodePath + '/history?hours=24', requestScope), detailScopeKey, historyCache, 4);
  const advertHistory = useRepeaterDetail(nodePath && withScopeParams(nodePath + '/adverts?hours=168', requestScope), detailScopeKey, advertCache, 2);
  const latestStatus = useRepeaterDetail(selectedId && withScopeParams('/api/node-status/latest', { network, observer: selectedId }),
    detailScopeKey, radioCache, 0.25);
  const radio = formatRadio(latestStatus.rows?.[0]?.radio);
  const links = neighbours.rows ?? [];
  const history = packetHistory.rows ?? [];
  const adverts = advertHistory.rows;
  const near = useMemo(() => currentNearby?.coords && currentIndex
    ? nearestRepeaters(currentIndex.filter(isPublicRepeater), currentNearby.coords, 10) : undefined, [currentNearby, currentIndex]);

  const searchResults = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (q.length < 2) return [];
    const matches = new Map(lookup.nodes.filter(isPublicRepeater).map(node => [node.node_id, node]));
    for (const node of currentIndex ?? []) {
      if (matches.size >= 10) break;
      if (!matches.has(node.node_id) && isPublicRepeater(node) && (node.name?.toLowerCase().includes(q)
        || node.public_key?.toLowerCase().includes(q) || node.iata?.toLowerCase().includes(q))) {
        matches.set(node.node_id, node);
      }
    }
    return [...matches.values()];
  }, [searchQuery, currentIndex, lookup.nodes]);
  // Keep archived matches in the same keyboard list. Only offer them after
  // a successful current lookup with no public matches.
  const searchOptions = useMemo<RepeaterOption[]>(() => {
    if (searchResults.length) return searchResults.map(node => ({
      id: node.node_id,
      name: node.name || 'Unknown',
      meta: (node.iata ? node.iata + ' · ' : '') + (node.public_key ?? node.node_id).slice(0, 16)
        + '… · ' + (node.is_online ? 'Online' : 'Offline'),
      record: null,
    }));
    if (nodeKey || currentNearby || !canSearch || lookup.status !== 'ready') return [];
    return matchRecords(searchQuery).slice(0, 10).map(record => ({
      id: 'archive-' + record.index,
      name: record.name,
      meta: 'DEV archive · 13 Dec 2026 · ' + record.lastHeard + ' UTC',
      record: record.index,
    }));
  }, [nodeKey, currentNearby, canSearch, lookup.status, searchResults, searchQuery]);

  const prediction = useMemo(() => adverts?.length ? predictNextAdvert(adverts) : null, [adverts]);
  const signalHealth = useMemo(() => summarizeSignalHealth(history), [history]);
  const linkHealth = useMemo(() => summarizeLinks(links), [links]);

  const hasPosition = selectedNode?.lat != null && selectedNode?.lon != null;
  const [conditionsAttempt, setConditionsAttempt] = useState(0);
  // Keyed by position and retry attempt so a previous site's weather can never
  // render under a newly selected repeater.
  const [loadedConditions, setLoadedConditions] = useState<{ key: string; value: SiteConditions | null } | null>(null);
  const conditionsKey = hasPosition
    ? `${selectedNode.lat},${selectedNode.lon}:${conditionsAttempt}` : null;
  const conditions = loadedConditions && conditionsKey === loadedConditions.key
    ? loadedConditions.value : undefined;
  useEffect(() => {
    if (selectedNode?.lat == null || selectedNode?.lon == null) return;
    const key = `${selectedNode.lat},${selectedNode.lon}:${conditionsAttempt}`;
    const controller = new AbortController();
    loadSiteConditions(selectedNode.lat, selectedNode.lon, { signal: controller.signal })
      .then(value => { if (!controller.signal.aborted) setLoadedConditions({ key, value }); })
      .catch(() => { if (!controller.signal.aborted) setLoadedConditions({ key, value: null }); });
    return () => controller.abort();
  }, [selectedId, selectedNode?.lat, selectedNode?.lon, conditionsAttempt]);

  const selectNode = (node: string) => {
    if (node === selectedId) detailHeading.current?.focus();
    else pendingFocus.current = node;
    if (node !== nodeKey) {
      if (searchQuery.trim()) remember({ query: searchQuery });
      setParams({ node });
    }
    searchInput.current?.blur();
    setNearby(undefined);
  };

  const changeQuery = (query: string) => {
    const nextQuery = query.slice(0, 160);
    setSearchQuery(nextQuery);
    // A new search clears the old selection. Back still opens its original URL.
    if (params.has('node') || params.has('q')) {
      setParams({ directory: '1' }, { replace: !params.has('node') });
    }
    pendingFocus.current = undefined;
    setNearby(undefined);
    locationRequest.current += 1;
  };

  const findNearby = () => {
    searchInput.current?.blur();
    const request = ++locationRequest.current;
    if (!navigator.geolocation) {
      setNearby({ key: detailScopeKey, status: 'Location is unavailable. Search by name or observer code.' });
      return;
    }
    setNearby({ key: detailScopeKey, status: 'Waiting for location permission…' });
    navigator.geolocation.getCurrentPosition(({ coords }) => {
      if (locationRequest.current !== request) return;
      setNearby({ key: detailScopeKey, status: 'Finding nearby repeaters…',
        coords: { latitude: coords.latitude, longitude: coords.longitude } });
    }, error => {
      if (locationRequest.current !== request) return;
      setNearby({ key: detailScopeKey, status: error.code === error.PERMISSION_DENIED
        ? 'Location access was denied. Search by name or observer code.'
        : 'Could not get your location. Search by name or observer code.' });
    }, { enableHighAccuracy: false, timeout: 10_000, maximumAge: 300_000 });
  };

  const copyPublicKey = async () => {
    if (!selectedNode?.public_key) return;
    const key = JSON.stringify([detailScopeKey, selectedNode.node_id]);
    try {
      await navigator.clipboard.writeText(selectedNode.public_key);
      setCopyFailed(undefined);
      setCopiedKey(key);
    } catch {
      setCopiedKey(undefined);
      setCopyFailed(key);
    }
  };
  const copyIdentity = selectedNode && JSON.stringify([detailScopeKey, selectedNode.node_id]);
  const canLoad = runtimeFeatures.privacyGeneration > 0;
  const loadingNodes = canLoad && needsNearbyIndex && currentIndex === undefined;
  const nodesError = !canLoad || (needsNearbyIndex && currentIndex === null);
  const retryIndex = () => {
    if (!canLoad) window.location.reload();
    else setIndexAttempt(value => value + 1);
  };
  const resolvingNode = Boolean(nodeKey) && directLookup.status === 'loading';
  return (
    <>
      <section className="repeater-page">
        <div className={selectedNode ? "site-content" : "site-content repeater-directory"}>
          <SitePageHeader title="Repeater search" subtitle="Network">
            <Link className="site-btn site-btn--ghost" to="/regions" aria-label="Browse regions" title="Browse regions">
              <NavigationIcon name="regions" />
            </Link>
            <Link className="site-btn site-btn--ghost" to="/topology" aria-label="View repeater links" title="View repeater links">
              <NavigationIcon name="topology" />
            </Link>
          </SitePageHeader>
          <div className="directory-source">
            <h2>DEV network</h2>
            <div className="directory-actions">
              <button type="button" className="site-btn site-btn--ghost repeater-locate" onClick={findNearby}>
                <svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8">
                  <circle cx="12" cy="12" r="8" /><circle cx="12" cy="12" r="3" />
                  <path d="M12 1v3m0 16v3M1 12h3m16 0h3" />
                </svg>
                Find nearby
              </button>
              <Link className="site-btn site-btn--ghost" to="/repeater"
                onClick={event => { if (searchQuery.trim() && !nodeKey) remember({ query: searchQuery }, event); }}>Archived repeaters</Link>
            </div>
          </div>
          <div className="repeater-search-tools">
            <span className="repeater-search-icon"><NavigationIcon name="search" /></span>
            {/* Keep the popup and its accessible list under one controller,
                including when Back restores an already populated input. */}
            <ComboBox className="repeater-search-box" items={searchOptions}
              inputValue={searchQuery} onInputChange={changeQuery} selectedKey={null}
              menuTrigger="focus" allowsCustomValue allowsEmptyCollection
              onSelectionChange={id => {
                const option = searchOptions.find(item => item.id === id);
                if (!option) return;
                if (option.record === null) return selectNode(option.id);
                remember({ query: searchQuery });
                setParams({ record: String(option.record) });
              }}>
              <Label className="ui-visually-hidden">Search repeaters</Label>
              <div className="ui-combobox__input-wrap">
                <Input ref={searchInput} className="repeater-search-box__input"
                  placeholder="Name, code or key prefix" maxLength={160} />
              </div>
              <Popover className="repeater-search-box__results" isNonModal>
                <ListBox<RepeaterOption> className="ui-combobox__listbox" renderEmptyState={() =>
                  <div className="repeater-search-box__no-results">
                    {!canSearch ? 'Type at least two characters'
                      : lookup.status === 'loading' ? <LoadingIndicator label="Loading repeaters..." variant="inline" />
                      : !canLoad || lookup.status === 'error' ? <span role="alert">Could not complete repeater search.</span>
                      : 'No matches on DEV or in the archive'}
                  </div>}>
                  {option => <ListBoxItem id={option.id} textValue={option.name} className="repeater-search-box__result">
                    <span className="repeater-search-box__result-name">{option.name}</span>
                    <span className="repeater-search-box__result-meta">{option.meta}</span>
                  </ListBoxItem>}
                </ListBox>
                {lookup.status === 'error' ? (
                  <button className="site-btn site-btn--ghost" type="button" onClick={() => {
                    if (!canLoad) window.location.reload();
                    else setSearchAttempt(value => value + 1);
                  }}>Retry search</button>
                ) : searchOptions.length > 0 && (
                  <div className="repeater-search-box__count">
                    {searchResults.length
                      ? searchResults.length + (searchResults.length === 1 ? ' result' : ' results')
                      : 'No current DEV matches · Archive only'}
                  </div>
                )}
              </Popover>
            </ComboBox>
          </div>
          {currentNearby && <p className="repeater-search-feedback" role="status">{near
            ? near.length ? 'Nearest repeaters with public positions.' : 'No repeaters with public positions are available.'
            : currentNearby.coords && nodesError ? 'Could not load nearby repeaters. Search by name or observer code.' : currentNearby.status}</p>}
          {near && near.length > 0 && <ol className="repeater-top-list__items repeater-nearby" aria-label="Nearby repeaters">
            {near.map(node => <li key={node.node_id}>
              <button type="button" className="repeater-top-list__item" onClick={() => selectNode(node.node_id)}>
                <span className="repeater-top-list__name">{node.name || node.node_id.slice(0, 16)}</span>
                {node.iata && <span className="repeater-top-list__adverts">{node.iata}</span>}
              </button>
            </li>)}
          </ol>}

          {!selectedNode ? (
            <div className="repeater-details-card">
              {requested.length && !resolvingNode ? (
                <div className="repeater-details-card__empty" role="status">
                  <h2>{directLookup.status === 'error' ? 'Could not open this repeater' : 'Repeater unavailable'}</h2>
                  <p>{directLookup.status === 'error' ? 'Try loading the repeater again, or look it up by name.'
                    : 'This link does not match a public repeater in the current network. Search for another repeater above.'}</p>
                  {directLookup.status === 'error' && <button type="button" className="site-btn site-btn--ghost"
                    onClick={retryIndex}>Retry repeater</button>}
                </div>
              ) : loadingNodes || resolvingNode ? (
                <LoadingIndicator label="Loading repeater index..." variant="block" />
              ) : nodesError ? (
                <div className="repeater-details-card__empty" role="alert">
                  <h3>Repeater index unavailable</h3>
                  <p>Search by name or try loading the full repeater index again.</p>
                  <button type="button" className="site-btn site-btn--ghost" onClick={retryIndex}>Retry repeaters</button>
                </div>
              ) : (
                <section className="repeater-top-list" aria-labelledby="activity-heading">
                  <div className="repeater-activity-heading">
                    <h2 id="activity-heading">Most active repeaters</h2>
                    <span>Last 24 hours</span>
                  </div>
                  {topAdverts.length ? (
                    <ol className="repeater-top-list__items">
                      {topAdverts.map((entry, index) => (
                        <li key={entry.node_id}>
                          <button type="button" className="repeater-top-list__item" onClick={() => selectNode(entry.node_id)}>
                            <span className="repeater-top-list__rank">{String(index + 1).padStart(2, '0')}</span>
                            <span className="repeater-top-list__name">{entry.name || entry.node_id.slice(0, 16)}</span>
                            <span className={entry.is_online ? 'repeater-status is-online' : 'repeater-status'}>
                              {entry.is_online ? 'Online' : 'Offline'}
                            </span>
                            <span className="repeater-activity-bar" aria-hidden="true">
                              <span style={{ width: `${100 * entry.adverts_in_window / Math.max(1, topAdverts[0].adverts_in_window)}%` }} />
                            </span>
                            <span className="repeater-top-list__adverts">
                              {entry.adverts_in_window.toLocaleString()} advert{entry.adverts_in_window !== 1 ? 's' : ''}
                            </span>
                            <svg aria-hidden="true" width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5">
                              <path d="m6 3 5 5-5 5" />
                            </svg>
                          </button>
                        </li>
                      ))}
                    </ol>
                  ) : (
                    <p className="repeater-search-feedback" role="status">
                      {top?.key === detailScopeKey ? 'No recent activity available. Search by name, code or key prefix.' : 'Loading activity…'}
                    </p>
                  )}
                </section>
              )}
            </div>
          ) : (
            <div className="repeater-details-card">
              <div className="repeater-details-card__header">
                <div className="repeater-details-card__identity">
                  <h2 ref={detailHeading} tabIndex={-1}>{selectedNode.name || 'Unnamed repeater'}</h2>
                  <span>Last heard {timeAgo(selectedNode.last_seen, { empty: 'unknown' })}</span>
                </div>
                <span className={`repeater-details-card__status ${selectedNode.is_online ? 'repeater-details-card__status--online' : 'repeater-details-card__status--offline'}`}>
                  {selectedNode.is_online ? 'Online' : 'Offline'}
                </span>
                <Link className="site-btn site-btn--primary" to={mapTarget(site, selectedNode)}
                  referrerPolicy="no-referrer">View on Live Map</Link>
                <Link className="site-btn site-btn--ghost" to={`/health-check?${new URLSearchParams({ node: selectedNode.node_id })}`}>
                  Health Check
                </Link>
              </div>

              <div className="repeater-details-card__section">
                <h3>
                  Details
                </h3>
                <div className="repeater-details-card__grid">
                  <div className="repeater-details-card__field">
                    <span className="repeater-details-card__label">Public Key</span>
                    <span className="repeater-details-card__value repeater-details-card__value--mono">
                      {selectedNode.public_key
                        ? `${selectedNode.public_key.slice(0, 16)}…${selectedNode.public_key.slice(-8)}`
                        : 'N/A'}
                    </span>
                    {selectedNode.public_key && (
                      <button
                        type="button"
                        className="repeater-details-card__copy-btn"
                        onClick={copyPublicKey}
                      >
                        {copiedKey === copyIdentity ? 'Copied' : 'Copy public key'}
                      </button>
                    )}
                    {copyFailed === copyIdentity && <span role="status">Could not copy the public key.</span>}
                  </div>
                  {[
                    ['Position', selectedNode.lat != null && selectedNode.lon != null
                      ? `${selectedNode.lat.toFixed(5)}, ${selectedNode.lon.toFixed(5)}` : 'Unknown'],
                    ['Elevation', selectedNode.elevation_m != null ? `${Math.round(selectedNode.elevation_m)} m` : 'N/A'],
                    ['Network', selectedNode.iata || 'N/A'], ['Hardware', selectedNode.hardware_model || 'Unknown'],
                    ...(radio ? [['Radio', radio]] : []),
                    ['Advert count', selectedNode.advert_count?.toLocaleString() || '0'],
                  ].map(([label, value]) => <div className="repeater-details-card__field" key={label}>
                    <span className="repeater-details-card__label">{label}</span>
                    <span className="repeater-details-card__value">{value}</span>
                  </div>)}
                  {prediction && (
                    <div className="repeater-details-card__field">
                      <span className="repeater-details-card__label">Predicted Next Advert</span>
                      <span className="repeater-details-card__value">
                        {prediction.samples >= 3 ? formatTimeUntil(prediction.nextAdvert) : 'Collecting data…'}
                      </span>
                      <span className="repeater-details-card__meta">
                        ~{formatInterval(prediction.avgInterval)} interval ({prediction.samples} samples{prediction.samples < 3 ? ' — need 3+' : ''})
                      </span>
                    </div>
                  )}
                  {adverts === null && <div role="status">
                    <p>Could not load advert history.</p>
                    <button type="button" className="site-btn site-btn--ghost" onClick={advertHistory.retry}>Retry adverts</button>
                  </div>}
                </div>
              </div>

              <>
                  <div className="repeater-details-card__section">
                    <h3>
                      Signal &amp; path health
                      <span className={`repeater-signal-band repeater-signal-band--${signalHealth.band}`}>
                        {SIGNAL_BAND_LABEL[signalHealth.band]}
                      </span>
                    </h3>
                    {packetHistory.rows === undefined ? (
                      <LoadingIndicator label="Loading signal history…" variant="inline" />
                    ) : packetHistory.rows === null ? (
                      <div role="status">
                        <p>Could not load packet history.</p>
                        <button type="button" className="site-btn site-btn--ghost" onClick={packetHistory.retry}>Retry packet history</button>
                      </div>
                    ) : signalHealth.samples === 0 ? (
                      <p className="repeater-details-card__empty-msg">
                        No packets heard from or by this repeater in the last 24 hours.
                      </p>
                    ) : (
                      <>
                        <p className="repeater-details-card__desc">{describeSignalHealth(signalHealth)}</p>
                        <TileGrid tiles={[
                          ['Packets sampled', signalHealth.samples.toLocaleString()],
                          ['Median SNR', num(signalHealth.snrMedian, ' dB', 1)],
                          ['SNR p10', num(signalHealth.snrP10, ' dB', 1)],
                          ['Median RSSI', num(signalHealth.rssiMedian, ' dBm')],
                          ['RSSI p10', num(signalHealth.rssiP10, ' dBm')],
                          ['Above 0 dB', signalHealth.strongShare === null ? 'N/A' : `${Math.round(signalHealth.strongShare * 100)}%`],
                          ['Median hops', signalHealth.hopMedian === null ? 'N/A' : formatHops(signalHealth.hopMedian)],
                          ['Hop p90', signalHealth.hopP90 === null ? 'N/A' : formatHops(signalHealth.hopP90)],
                        ]} />
                      </>
                    )}

                    {neighbours.rows === undefined ? (
                      <LoadingIndicator label="Loading link evidence…" variant="inline" />
                    ) : neighbours.rows === null ? (
                      <div role="status">
                        <p>Could not load confirmed links.</p>
                        <button type="button" className="site-btn site-btn--ghost" onClick={neighbours.retry}>Retry confirmed links</button>
                      </div>
                    ) : linkHealth.total === 0 ? (
                      <p className="repeater-details-card__empty-msg">
                        No confirmed links recorded for this repeater yet.
                      </p>
                    ) : (
                      <>
                        <TileGrid tiles={[
                          ['Confirmed links', String(linkHealth.total)],
                          ['Active links (72h)', String(linkHealth.active72h)],
                          ['Median predicted loss', num(linkHealth.medianLossDb, ' dB')],
                        ]} />
                        <p className="repeater-details-card__meta">
                          Link evidence covers all recorded history; “active” means at least one recorded packet in the last 72 hours.
                        </p>
                      </>
                    )}

                    {(signalHealth.samples > 0 || linkHealth.total > 0) && (
                      <details className="repeater-details-card__explain">
                        <summary>How this is measured</summary>
                        <p>
                          Signal figures come from the newest 500 packets in the last 24 hours that this node either
                          received or originated — the same rows as the Recent Packets table below. RSSI and SNR are
                          measured by whichever node received the packet, and hop counts are what the packet carried.
                        </p>
                        <p>
                          Link figures are not limited to 24 hours. An active link has at least one recorded packet in
                          the last 72 hours; those counts are source/receiver pairs including relayed traffic, so
                          activity does not prove traffic crossed that path directly. Predicted loss is the terrain
                          (ITM) estimate — a lower number is an easier path, not a measured signal.
                        </p>
                        <p>
                          This is what our observers actually heard, not a coverage prediction and not a score.
                        </p>
                      </details>
                    )}
                  </div>

                  <div className="repeater-details-card__section">
                    <h3>Conditions at this site</h3>
                    {!hasPosition ? (
                      <p className="repeater-details-card__empty-msg">
                        This repeater has no public position, so local conditions are not shown.
                      </p>
                    ) : conditions === undefined ? (
                      <LoadingIndicator label="Loading local conditions…" variant="inline" />
                    ) : conditions === null ? (
                      <div role="status">
                        <p>Could not load local conditions.</p>
                        <button type="button" className="site-btn site-btn--ghost" onClick={() => setConditionsAttempt(value => value + 1)}>
                          Retry conditions
                        </button>
                      </div>
                    ) : (
                      <>
                        <SiteConditionsReadings conditions={conditions} />
                        <TileGrid tiles={[
                          ['Precipitation (last hour)', num(conditions.precipitationNowMm, ' mm', 1)],
                          ['Precipitation next 24h', num(conditions.precipitationNext24hMm, ' mm', 1)],
                          ['Max gust next 24h', num(windMph(conditions.maxGustNext24hKmh) ?? null, ' mph')],
                          ['Today (UTC) high / low', conditions.todayHighC === null || conditions.todayLowC === null ? 'N/A'
                            : `${conditions.todayHighC.toFixed(1)}°C / ${conditions.todayLowC.toFixed(1)}°C`],
                        ]} />
                        <p className="repeater-details-card__meta">
                          <a href="https://open-meteo.com/" target="_blank" rel="noopener noreferrer">Weather data by Open-Meteo.com</a>
                          {' · '}Modelled conditions · {weatherSourceTime(conditions.observedAt)}
                          {' · '}<Link to="/tropo">5-day ducting forecast</Link>
                        </p>
                      </>
                    )}
                  </div>

                  <div className="repeater-details-card__section">
                    <h3>
                      Confirmed Neighbours {links.length > 0 && <span className="repeater-details-card__count-badge">{links.length}</span>}
                    </h3>
                    {neighbours.rows === undefined ? <LoadingIndicator label="Loading neighbours…" variant="inline" />
                      : neighbours.rows === null ? <div role="status"><p>Could not load neighbours.</p>
                        <button type="button" className="site-btn site-btn--ghost" onClick={neighbours.retry}>Retry neighbours</button>
                      </div> : <ConfirmedNeighbours links={links} />}
                  </div>

                  <div className="repeater-details-card__section">
                    <h3>
                      Recent Packets {history.length > 0 && <span className="repeater-details-card__count-badge">{history.length}</span>}
                    </h3>
                    {packetHistory.rows === undefined ? <LoadingIndicator label="Loading packet history…" variant="inline" />
                      : packetHistory.rows === null ? <div role="status"><p>Could not load packet history.</p>
                        <button type="button" className="site-btn site-btn--ghost" onClick={packetHistory.retry}>Retry packet history</button>
                      </div> : history.length === 0 ? (
                      <p className="repeater-details-card__empty-msg">No packet history available for this node.</p>
                    ) : (
                      <>
                        <p className="repeater-details-card__desc">Last 24 hours of packet activity</p>
                        <div className="repeater-details-card__table-wrap">
                          <table className="repeater-details-card__table">
                            <thead>
                              <tr>
                                <th scope="col">Time</th>
                                <th scope="col">Hops</th>
                                <th scope="col">RSSI</th>
                                <th scope="col">SNR</th>
                                <th scope="col">From</th>
                              </tr>
                            </thead>
                            <tbody>
                              {history.slice(0, 50).map((pkt, idx) => (
                                <tr key={idx}>
                                  <td>{timeAgo(pkt.time)}</td>
                                  <td>{pkt.hop_count ?? '-'}</td>
                                  <td>{pkt.rssi ?? '-'}</td>
                                  <td>{pkt.snr ?? '-'}</td>
                                  <td>{pkt.src_node_id?.slice(0, 12) || '-'}...</td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      </>
                    )}
                  </div>
              </>
            </div>
          )}
        </div>
      </section>
    </>
  );
};
