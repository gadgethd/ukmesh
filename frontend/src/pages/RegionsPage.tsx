import { SitePageHeader } from './shared/SitePageHeader.js';
import React, { lazy, useCallback, useEffect, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { getCurrentSite } from '../config/site.js';
import type { SiteConfig } from '../config/site.js';
import { FAIL_CLOSED_RUNTIME_FEATURES, useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { fetchJson, withScopeParams } from '../utils/api.js';
import { liveMapLink } from '../utils/exploreLinks.js';
import { validRegionName } from '../utils/regionUrlState.js';
import { scopeKey } from '../utils/scope.js';
import {
  compactNumber,
  confidenceFor,
  formatGeneratedAt,
  isEstablished,
  regionPolygons,
  isRegionSummaryPayload,
  isRegionRepeatersPayload,
  isUnattributedPayload,
  memberIdSet,
  regionColor,
  regionsForDisplay,
  type RegionRepeater,
  type RegionRepeatersPayload,
  type RegionSummary,
  type RegionSummaryPayload,
  type UnattributedPayload,
} from '../features/regions/model.js';
import './regions-page.css';

const RegionsMap = lazy(() => import('../components/Map/RegionsMap.js').then(module => ({ default: module.RegionsMap })));

const CONFIDENCE_LABELS: Record<string, string> = {
  confirmed: 'Strong evidence — 4 or more scoped packets',
  probable: 'Moderate evidence — 2-3 scoped packets',
  single: 'Single observation — could be chance',
};

export const RegionsPage: React.FC = () => {
  const site = getCurrentSite();
  const runtime = useRuntimeFeatures();
  const { privacyGeneration, regionScoping } = runtime;
  const network = site.networkFilter ?? site.network;
  const observer = site.observerId;
  const [focus, setFocus] = useState<{ lat: number; lon: number }>();
  const [cities, setCities] = useState<GeoJSON.Feature[]>([]);
  const [unnamedPreference, setUnnamedVisible] = useState<boolean>();
  const [attempt, setAttempt] = useState(0);
  const key = scopeKey({ network, observer, privacyGeneration });
  const [result, setResult] = useState<{ key: string; attempt: number; data: {
    summary: RegionSummaryPayload; repeatersPayload: RegionRepeatersPayload; unattributedPayload: UnattributedPayload | null;
  } | null }>();
  const current = result?.key === key && result.attempt === attempt ? result.data : undefined;
  const { summary, repeatersPayload, unattributedPayload } = current ?? {};
  const error = current === null || runtime === FAIL_CLOSED_RUNTIME_FEATURES;
  const [params, setParams] = useSearchParams();
  const regionValues = params.getAll('region');
  const requestedRegion = regionValues.length === 1 && validRegionName(regionValues[0] ?? '') ? regionValues[0] : undefined;
  const [nodeSelection, setNodeSelection] = useState<{ key: string; region: string | undefined; id: string }>();
  const selectedNodeId = nodeSelection?.key === key && nodeSelection.region === requestedRegion ? nodeSelection.id : null;
  const [shapesVisible, setShapesVisible] = useState(true);
  const [repeatersVisible, setRepeatersVisible] = useState(true);
  const [roleFilter, setRoleFilter] = useState<'repeaters' | 'all'>('repeaters');
  const [statusFilter, setStatusFilter] = useState<'all' | 'green' | 'red'>('all');
  const [includeLowConfidence, setIncludeLowConfidence] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    // Wait for the initial authority snapshot; starting at generation zero
    // would fetch, display, then discard the same workspace as config arrives.
    if (privacyGeneration < 1) return () => controller.abort();
    Promise.all([
      fetchJson<RegionSummaryPayload>(
        withScopeParams('/api/regions/summary', { network, observer }),
        { signal: controller.signal, cache: 'no-store' },
        { timeoutMs: 15_000, maxBytes: 8 * 1024 * 1024, validate: isRegionSummaryPayload },
      ),
      fetchJson<RegionRepeatersPayload>(
        withScopeParams('/api/regions/repeaters', { network, observer }),
        { signal: controller.signal, cache: 'no-store' },
        { timeoutMs: 15_000, maxBytes: 8 * 1024 * 1024, validate: isRegionRepeatersPayload },
      ),
      fetchJson<UnattributedPayload>(
        withScopeParams('/api/regions/unattributed', { network, observer }),
        { signal: controller.signal, cache: 'no-store' },
        { timeoutMs: 15_000, maxBytes: 4 * 1024 * 1024, validate: isUnattributedPayload },
      ).catch(() => null),
    ])
      .then(([nextSummary, nextRepeaters, nextUnattributed]) => {
        if (controller.signal.aborted) return;
        setResult({ key, attempt, data: { summary: nextSummary, repeatersPayload: nextRepeaters, unattributedPayload: nextUnattributed } });
      })
      .catch(() => {
        if (!controller.signal.aborted) setResult({ key, attempt, data: null });
      });
    return () => controller.abort();
  }, [network, observer, privacyGeneration, attempt, key]);

  const regions = useMemo(() => summary?.regions ?? [], [summary]);
  const displayRegions = useMemo(
    () => regionsForDisplay(regions, includeLowConfidence),
    [regions, includeLowConfidence],
  );
  const hiddenRegionCount = regions.length - displayRegions.length;
  const repeaters = useMemo(() => repeatersPayload?.repeaters ?? [], [repeatersPayload]);
  const unattributedClusters = useMemo(
    () => unattributedPayload?.clusters ?? [],
    [unattributedPayload],
  );
  function nearby(cluster: { id: string; lat: number; lon: number }) {
    let best = 45, label = 'Unnamed ' + cluster.id.toUpperCase();
    for (const { geometry, properties } of cities) {
      if (geometry.type !== 'Point') continue;
      const [lon, lat] = geometry.coordinates;
      const distance = Math.hypot((lat! - cluster.lat) * 111, (lon! - cluster.lon) * 111 * Math.cos(cluster.lat * Math.PI / 180));
      if (distance < best) {
        best = distance;
        label = 'Near ' + properties?.['name'];
      }
    }
    return label;
  }
  const stats = useMemo(() => {
    let scopedPackets = 0;
    let memberships = 0;
    for (const region of regions) {
      scopedPackets += region.packetsTotal;
      memberships += region.memberCount;
    }
    let green = 0;
    let red = 0;
    for (const repeater of repeaters) {
      if (repeater.status === 'green') green += 1;
      else red += 1;
    }
    return {
      regions: regions.length,
      scopedPackets,
      memberships,
      green,
      red,
      unnamedClusters: unattributedPayload?.totals.clusters ?? 0,
      unnamedPackets: unattributedPayload?.totals.packets ?? 0,
    };
  }, [regions, repeaters, unattributedPayload]);
  const selectedRegionData = useMemo(
    () => regions.find((region) => region.name === requestedRegion) ?? null,
    [regions, requestedRegion],
  );
  const selectedRegion = selectedRegionData?.name ?? null;
  const unnamedVisible = unnamedPreference ?? !selectedRegion;
  const availableRegions = selectedRegionData && !displayRegions.includes(selectedRegionData)
    ? [selectedRegionData, ...displayRegions] : displayRegions;
  const selectedRepeater = useMemo(
    () => repeaters.find((repeater) => repeater.nodeId === selectedNodeId) ?? null,
    [repeaters, selectedNodeId],
  );
  const memberIds = useMemo(
    () => (selectedRegionData ? memberIdSet(selectedRegionData) : null),
    [selectedRegionData],
  );
  const handleRegionSelect = useCallback((region: string | null) => {
    const next = new URLSearchParams(params);
    if (region) next.set('region', region);
    else next.delete('region');
    if (next.toString() !== params.toString()) setParams(next);
    setNodeSelection(undefined);
  }, [params, setParams]);
  const handleRepeaterSelect = useCallback((nodeId: string) => {
    setNodeSelection({ key, region: requestedRegion, id: nodeId });
  }, [key, requestedRegion]);
  const handleLowConfidenceToggle = useCallback((checked: boolean) => {
    setIncludeLowConfidence(checked);
    if (!checked && selectedRegionData && !isEstablished(selectedRegionData)) handleRegionSelect(null);
  }, [handleRegionSelect, selectedRegionData]);
  const generatedLabel = formatGeneratedAt(summary?.generatedAt ?? null);

  return (
    <div className="regions-page site-content">
      <SitePageHeader title="MeshCore regions" subtitle="Network" />
      <div className="regions-page__toolbar">
        <div className="regions-page__controls">
          <label className="regions-page__toggle">Roles
            <select
              className="site-select"
              value={roleFilter}
              onChange={(event) => setRoleFilter(event.target.value === 'all' ? 'all' : 'repeaters')}
            >
              <option value="repeaters">Repeaters only</option>
              <option value="all">All roles</option>
            </select>
          </label>
          <label className="regions-page__toggle">Status
            <select
              className="site-select"
              value={statusFilter}
              onChange={(event) => {
                const value = event.target.value;
                setStatusFilter(value === 'green' || value === 'red' ? value : 'all');
              }}
            >
              <option value="all">All</option>
              <option value="green">Relayed traffic</option>
              <option value="red">No relay seen</option>
            </select>
          </label>
          <label className="regions-page__toggle">Region
            <select
              className="site-select"
              aria-label="Filter by region"
              value={selectedRegion ?? ''}
              onChange={(event) => handleRegionSelect(event.target.value || null)}
            >
              <option value="">All regions</option>
              {availableRegions.map((region) => (
                <option key={region.name} value={region.name}>{region.name}</option>
              ))}
            </select>
          </label>
        </div>
        <div className="regions-page__layers">
          <label className="regions-page__toggle">
            <input type="checkbox" checked={shapesVisible} onChange={(event) => setShapesVisible(event.target.checked)} />
            Region shapes
          </label>
          <label className="regions-page__toggle">
            <input type="checkbox" checked={repeatersVisible} onChange={(event) => setRepeatersVisible(event.target.checked)} />
            Repeaters
          </label>
          <label
            className="regions-page__toggle"
            title="Regions with 1-2 observed packets — may be chance matches or one-off tests"
          >
            <input
              type="checkbox"
              checked={includeLowConfidence}
              onChange={(event) => handleLowConfidenceToggle(event.target.checked)}
            />
            Low-confidence regions{hiddenRegionCount > 0 ? ` (${hiddenRegionCount})` : ''}
          </label>
          <label className="regions-page__toggle">
            <input
              type="checkbox"
              disabled={!unattributedPayload}
              checked={Boolean(unattributedPayload) && unnamedVisible}
              onChange={(event) => setUnnamedVisible(event.target.checked)}
            />
            Unnamed footprints{stats.unnamedClusters > 0 ? ` (${stats.unnamedClusters})` : ''}
          </label>
        </div>
      </div>

      {error && <div className="regions-page__error" role="alert">
        <p>Could not load the regions list.</p>
        <button type="button" className="site-btn site-btn--ghost" onClick={() => {
          if (privacyGeneration < 1) window.location.reload();
          else setAttempt(value => value + 1);
        }}>Retry regions</button>
      </div>}
      {summary && !unattributedPayload && <div role="status" className="regions-page__note">
        <p>Unnamed footprints are unavailable.</p>
        <button type="button" className="site-btn site-btn--ghost" onClick={() => setAttempt(value => value + 1)}>Retry footprints</button>
      </div>}
      {!summary && !error && <div className="regions-page__pending"><LoadingIndicator label="Loading region scoping…" variant="inline" /></div>}
      {summary && regionValues.length > 0 && !selectedRegionData && <div className="regions-page__error" role="status">
        <p>This region is unavailable. Choose another region or browse all regions.</p>
        <button type="button" className="site-btn site-btn--ghost" onClick={() => handleRegionSelect(null)}>Browse all regions</button>
      </div>}

      {summary && (
        <>
          <div className="regions-page__workspace">
            <div className="regions-page__stage">
              <LazyMapBoundary className="regions-page__map" label="Regional repeater map">
                <RegionsMap
                  regions={availableRegions}
                  repeaters={repeaters}
                  shapesVisible={shapesVisible}
                  repeatersVisible={repeatersVisible}
                  focus={focus}
                  onCities={setCities}
                  unattributed={unattributedClusters}
                  unattributedVisible={unnamedVisible}
                  roleFilter={roleFilter}
                  statusFilter={statusFilter}
                  regionFilter={selectedRegion}
                  memberIds={memberIds}
                  selectedRegion={selectedRegion}
                  selectedNodeId={selectedNodeId}
                  network={network}
                  observer={observer}
                  privacyGeneration={privacyGeneration}
                  onRegionSelect={handleRegionSelect}
                  onRepeaterSelect={handleRepeaterSelect}
                />
              </LazyMapBoundary>
              <div className="regions-page__map-legend" aria-label="Regions map legend">
                <span><i className="regions-page__legend-swatch" />Relayed traffic</span>
                <span><i className="regions-page__legend-swatch regions-page__legend-swatch--red" />No relay seen</span>
                <span><i className="regions-page__legend-swatch regions-page__legend-swatch--area" />Region</span>
                <span><i className="regions-page__legend-swatch regions-page__legend-swatch--unnamed" />Unnamed</span>
              </div>
            </div>

            <aside className="regions-page__side" key={selectedNodeId ?? selectedRegion ?? ""}>
              {selectedRepeater ? (
                <RepeaterPanel
                  repeater={selectedRepeater}
                  site={site}
                  region={regionScoping ? selectedRegion : null}
                  onClear={() => setNodeSelection(undefined)}
                />
              ) : selectedRegionData ? (
                <RegionPanel
                  region={selectedRegionData}
                  mapUrl={regionScoping ? site.mapHomeUrl : undefined}
                  onMemberSelect={handleRepeaterSelect}
                  onClear={() => handleRegionSelect(null)}
                />
              ) : (
                <>
                  <div className="regions-page__ranking"><h2>Most active regions</h2><span>Packets</span></div>
                  {displayRegions.length === 0 && <p className="regions-page__note">No matching regions. Try including low-confidence regions.</p>}
                  <ol className="regions-page__list">
                    {displayRegions.slice(0, includeLowConfidence ? 50 : 15).map((region) => (
                      <li key={region.name}>
                        <button
                          type="button"
                          title={`${region.name} — ${region.packetsTotal} scoped packets${isEstablished(region) ? '' : ' (low confidence)'}`}
                          onClick={() => handleRegionSelect(region.name)}
                        >
                          <span>
                            <i style={{ backgroundColor: regionColor(region.name) }} />
                            {region.name}
                            {!isEstablished(region) && <em className="regions-page__low-tag">low</em>}
                          </span>
                          <strong>{compactNumber(region.packetsTotal)}</strong>
                        </button>
                      </li>
                    ))}
                  </ol>
                  {unattributedPayload && unattributedPayload.clusters.length > 0 && (
                    <>
                      <h2>Unnamed footprints</h2>
                      <p className="regions-page__note">{compactNumber(unattributedPayload.totals.packets)} packets had no matching public region name. Select a location to zoom in.</p>
                      <ol className="regions-page__list">
                        {unattributedClusters.map((cluster) => (
                          <li key={cluster.id}>
                            <button type="button" onClick={() => {
                              setUnnamedVisible(true);
                              setFocus({ ...cluster });
                              document.querySelector('.regions-page__map')?.scrollIntoView({ block: 'nearest' });
                            }}
                              title={cluster.topNodes.length > 0
                                ? cluster.topNodes.map((node) => `${node.name ?? node.nodeId.slice(0, 8)} (${node.packets})`).join(', ')
                                : 'No located nodes'}
                            >
                              <span>
                                <i className="regions-page__unnamed-dot" />
                                {nearby(cluster)} · {cluster.nodeCount} {cluster.nodeCount === 1 ? 'node' : 'nodes'}
                              </span>
                              <strong>{compactNumber(cluster.packets)}</strong>
                            </button>
                          </li>
                        ))}
                      </ol>
                    </>
                  )}
                </>
              )}
            </aside>
          </div>
          <div className="regions-page__context">
            <details>
              <summary>How to read this map</summary>
              <p>Regions can overlap. Shared relays carry less weight. Select a region to isolate it.</p>
              <p>Amber outlines show unnamed traffic.</p>
              <p>Scotland and Island of Ireland data includes observations from <a href="https://stream.scotmesh.net/" target="_blank" rel="noopener noreferrer">ScotMesh Stream</a>.</p>
            </details>
            <span>Last {summary.windowDays ?? 92} days{generatedLabel ? ` · Updated ${generatedLabel}` : ''}</span>
          </div>
          <div className="regions-page__stats">
            {[
              ['observed regions', stats.regions], ['scoped packets', compactNumber(stats.scopedPackets)],
              ['region-capable nodes', compactNumber(stats.green)], ['no scoped relay observed', compactNumber(stats.red)],
              ['relay memberships', compactNumber(stats.memberships)], ['unnamed footprints', unattributedPayload ? compactNumber(stats.unnamedClusters) : 'Unavailable'],
            ].map(([label, value]) => <div key={label}><strong>{value}</strong><span>{label}</span></div>)}
          </div>
        </>
      )}
    </div>
  );
};

export function RepeaterPanel({ repeater, site, region, onClear }: {
  repeater: RegionRepeater;
  site: SiteConfig;
  region?: string | null;
  onClear: () => void;
}): React.ReactElement {
  const regionEntries = Object.entries(repeater.regions).sort((a, b) => b[1] - a[1]).slice(0, 12);
  const tier = repeater.status === 'green' ? confidenceFor(repeater.scopedPackets) : null;
  const regionCount = Object.keys(repeater.regions).length;
  return (
    <div className="regions-page__selected">
      <h2>Selected repeater</h2>
      <strong>{repeater.name ?? repeater.nodeId.slice(0, 12)}</strong>
      <span className={`regions-page__badge regions-page__badge--${repeater.status}`}>
        {repeater.status === 'green' ? 'Region-capable' : 'No scoped relay observed'}
      </span>
      <span>{tier
        ? `${compactNumber(repeater.scopedPackets)} scoped packets · ${regionCount} qualifying regions`
        : `${compactNumber(repeater.unscopedPackets7d)} unscoped packets in 7 days`}</span>
      {tier && <span className="regions-page__note">{CONFIDENCE_LABELS[tier]}</span>}
      {regionEntries.length > 0 && (
        <div className="regions-page__chips">
          {regionEntries.map(([name, packets]) => (
            <span key={name} className="regions-page__chip">{name} <strong>{compactNumber(packets)}</strong></span>
          ))}
        </div>
      )}
      {repeater.lat != null && repeater.lon != null && (
        <a
          className="site-btn site-btn--primary"
          href={liveMapLink(site.mapHomeUrl, { region: region ?? undefined,
            node: { id: repeater.nodeId, lat: repeater.lat, lon: repeater.lon } })}
        >
          Zoom to repeater on live map
        </a>
      )}
      <button type="button" className="regions-page__clear" onClick={onClear}>Clear selection</button>
    </div>
  );
}

export function RegionPanel({ region, mapUrl, onMemberSelect, onClear }: {
  region: RegionSummary;
  mapUrl?: string;
  onMemberSelect: (nodeId: string) => void;
  onClear: () => void;
}): React.ReactElement {
  const topMembers = [...region.members].sort((a, b) => b.packets - a.packets).slice(0, 10);
  return (
    <div className="regions-page__selected">
      <h2>Selected region</h2>
      <strong><i className="regions-page__region-dot" style={{ backgroundColor: regionColor(region.name) }} />{region.name}</strong>
      <span className="regions-page__badge regions-page__badge--muted">{CONFIDENCE_LABELS[region.confidence]}</span>
      <span>
        {compactNumber(region.packetsTotal)} scoped packets · {region.memberCount} significant relay
        members ({region.repeaterMemberCount} repeaters)
      </span>
      <p className="regions-page__note">
        {regionPolygons(region).length
          ? 'Estimated from nearby relays.'
          : 'Too little local evidence to estimate an area.'}
      </p>
      {mapUrl && <a className="site-btn site-btn--primary" href={liveMapLink(mapUrl, { region: region.name })}>Open region on Live Map</a>}
      {topMembers.length > 0 ? (
        <>
          <span className="regions-page__note">Top relay members</span>
          <ol className="regions-page__list">
            {topMembers.map((member) => (
              <li key={member.nodeId}>
                <button type="button" title={member.name ?? member.nodeId} onClick={() => onMemberSelect(member.nodeId)}>
                  <span>{member.name ?? member.nodeId.slice(0, 10)}</span>
                  <strong>{compactNumber(member.packets)}</strong>
                </button>
              </li>
            ))}
          </ol>
        </>
      ) : (
        <span>No confirmed relays reached the 10% threshold.</span>
      )}
      <button type="button" className="regions-page__clear" onClick={onClear}>Clear selection</button>
    </div>
  );
}
