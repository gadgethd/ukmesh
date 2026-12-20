import { lazy, useCallback, useMemo } from 'react';
import { useLocation, useSearchParams } from 'react-router';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { regionNames as names } from './ukmesh/regionNames.js';
import { regionColor } from '../features/regions/model.js';
import { regions, namedPackets, overlap, roleOptions, scopeEvidence, statusOptions, type AreaRole, type AreaStatus } from './ukmesh/archivedRegions.js';
import { defaultRegionFilters, regionFilters, regionSearch, type RegionFilters } from './ukmesh/regionFilters.js';
import './regions-page.css';
import './network-view.css';
import './regional-activity.css';

const RegionsMap = lazy(() => import('../components/Map/RegionsMap.js').then(module => ({ default: module.RegionsMap })));
const format = new Intl.NumberFormat('en-GB').format;
const percent = new Intl.NumberFormat('en-GB', { style: 'percent', maximumFractionDigits: 1 }).format;

function RegionMethods() {
  return <details className="regional-methods">
    <summary>How we count</summary>
    <p>Share is the proportion of the {format(namedPackets)} distinct flood packets in the listed scopes.
      A packet can pass through several areas.
      Filters change the dots. The outlines and totals use the whole scope.</p>
    <p>We list scopes with at least four packets. A named area needs an unambiguous 2- or 3-byte
      repeater ID on at least three packets and at least 10% of that scope’s traffic.</p>
    <p>Locations are rounded to a 0.05° grid. {overlap.sharedAreas} of {overlap.namedAreas} named
      areas appear in multiple scopes. Outlines need nearby evidence. The map cannot confirm
      repeater membership or local coverage.</p>
  </details>;
}

export function RegionsPage() {
  const [params, setParams] = useSearchParams();
  const { state } = useLocation();
  const { filters, notice } = regionFilters(params);
  const { role, status, shapes, points } = filters;
  const region = regions.find(r => r.name === filters.region);
  const { packets, areaTotal, areas } = useMemo(() => scopeEvidence(region, role, status), [region, role, status]);
  // Selected areas are transient browser history state. Links carry filters
  // and layers only, without any coordinates or individual radio identifiers.
  const cell = points && state?.relayArea ? areas.find(area => area.nodeId === state.relayArea) : undefined;
  const message = notice || state?.regionNotice;
  const rows = cell ? regions.filter(r => cell.regions[r.name]) : regions;
  const sparse = region && !region.footprint?.length;
  const canReset = region || role !== 'members' || status !== 'all' || !points || !shapes || cell;
  const change = useCallback((patch: Partial<RegionFilters>) => {
    // Read the latest location so rapid map and form actions compose.
    const previous = new URLSearchParams(window.location.search);
    const next = regionFilters(previous, patch);
    setParams(regionSearch(previous, next.filters), {
      preventScrollReset: true, state: { regionNotice: next.notice },
    });
  }, [setParams]);
  const selectRegion = useCallback((region: string) => change({region}), [change]);
  const selectArea = useCallback((relayArea: string | null) => {
    setParams(new URLSearchParams(window.location.search), {
      preventScrollReset: true, state: { relayArea },
    });
  }, [setParams]);

  return <div className="regions-page site-content">
    <SitePageHeader title="MeshCore regions" subtitle="Network"/>
    <section className="mesh-atlas mesh-regions">
      <aside className="atlas-rail">
        <header>
          <h2>Regional activity</h2>
          <time dateTime="2026-11-10">Archive · 10 Nov 2026 · UTC</time>
          {canReset && <button type="button" onClick={() => change(defaultRegionFilters)}>Reset filters</button>}
        </header>
        <label className="atlas-filter">Region
          <select className="site-select" aria-label="Filter by region" value={filters.region} onChange={e => selectRegion(e.target.value)}>
            <option value="">All regions</option>
            {regions.map(r => <option key={r.name} value={r.name}>{names[r.name] ?? r.name} · #{r.name}</option>)}
          </select>
        </label>
        <div className="atlas-filters">
          <label className="atlas-filter">Relay role
            <select className="site-select" value={role} onChange={e => change({role:e.target.value as AreaRole})}>
              {Object.entries(roleOptions).filter(([key]) => !region || key !== 'all')
                .map(([key,label]) => <option key={key} value={key}>{label}</option>)}
            </select>
          </label>
          <label className="atlas-filter">Traffic status
            <select className="site-select" value={status} onChange={e => change({status:e.target.value as AreaStatus})}>
              {Object.entries(statusOptions).filter(([key]) => key !== 'other' || role === 'all')
                .map(([key,label]) => <option key={key} value={key}>{label}</option>)}
            </select>
          </label>
        </div>
        <div className="atlas-layers">
          <label><input type="checkbox" checked={shapes} onChange={e => change({shapes:e.target.checked})}/>Region shapes</label>
          <label><input type="checkbox" checked={points} onChange={e => change({points:e.target.checked})}/>Relay areas</label>
        </div>
        <div className="atlas-stats" role="status" aria-atomic="true">
          <div>{region ? 'Scope total' : 'Named scope total'}
            <strong>{format(packets)} <small>packets</small></strong>
          </div>
          <div>{points ? 'Areas shown' : 'Matching areas'}
            <strong>{format(areas.length)} <small>of</small> {format(areaTotal)}</strong>
          </div>
        </div>
        {message && <small role="status">{message}</small>}
        {sparse && <small role="status">Too little nearby evidence for an outline.</small>}
        {!areas.length && <small role="status">No areas match these filters.</small>}
        {cell && <div className="regional-selection">
          <strong>{cell.name}</strong>
          <button type="button" onClick={() => selectArea(null)}>Back to areas</button>
          <small>{format(cell.scopedPackets)} scoped · {format(cell.unscopedPackets7d)} unscoped</small>
        </div>}
        <div className="atlas-label">
          <span>{cell ? 'Scopes here' : 'Regions'}</span>
          {!cell && <span>Share</span>}
          <span>Packets</span>
        </div>
        <div className="atlas-ranking">
          {!rows.length && <small>No named scope in this area</small>}
          {rows.map(r => <button type="button" key={r.name} aria-pressed={region === r}
            onClick={() => selectRegion(region === r ? '' : r.name)}>
            <i style={{background:regionColor(r.name)}}/>
            <span>{names[r.name] ?? r.name}<small>#{r.name}{!cell && ' · ' + r.members.length + (r.members.length === 1 ? ' area' : ' areas')}</small></span>
            {!cell && <span className="regional-share"><span className="ui-visually-hidden">Share of listed scopes </span>
              {percent(r.packetsTotal / namedPackets)}
            </span>}
            <b>{format(cell?.regions[r.name] ?? r.packetsTotal)}</b>
          </button>)}
        </div>
        <RegionMethods/>
      </aside>
      <LazyMapBoundary className="regions-page__map" label="Observed relay areas">
        <RegionsMap regions={regions} repeaters={areas} shapesVisible={shapes} repeatersVisible={points}
          unattributed={[]} unattributedVisible={false} roleFilter="repeaters" statusFilter="all"
          regionFilter={region?.name ?? null} memberIds={null} selectedRegion={region?.name ?? null}
          selectedNodeId={cell?.nodeId ?? null} network="ukmesh-archive" privacyGeneration={1}
          onRegionSelect={selectRegion} onRepeaterSelect={selectArea}
          onShowLayers={() => change({shapes:true,points:true})}/>
      </LazyMapBoundary>
    </section>
  </div>;
}
