import { lazy, useCallback, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { regionColor } from '../features/regions/model.js';
import {regions, cells, filterAreas, roleOptions, statusOptions, type AreaRole, type AreaStatus} from './ukmesh/archivedRegions.js';
import './regions-page.css';
import './network-view.css';

const RegionsMap = lazy(() => import('../components/Map/RegionsMap.js').then(module => ({ default: module.RegionsMap })));
const noCities = () => {};

const names: Record<string, string> = {
  sco: 'Scotland', ioi: 'Island of Ireland', yorkshire: 'Yorkshire', 'eng-ne': 'North East England',
  'eng-ne-admin': 'North East admin', 'sco-admin': 'Scotland admin', northwest: 'North West',
  fif: 'Fife', sheffield: 'Sheffield', wls: 'Wales',
};

export function RegionsPage() {
  const [params,setParams] = useSearchParams();
  const region = regions.find(r => r.name === params.get('region'));
  const roleParam = params.get('areas') as AreaRole | null;
  const statusParam = params.get('traffic') as AreaStatus | null;
  const role = roleParam && Object.prototype.hasOwnProperty.call(roleOptions,roleParam) && (!region||roleParam!=='all') ? roleParam : 'members';
  const status = statusParam && Object.prototype.hasOwnProperty.call(statusOptions,statusParam) && (role==='all'||statusParam!=='other') ? statusParam : 'all';
  const repeaters = useMemo(()=>filterAreas(region?.name,role,status),[region,role,status]);
  const [shapes,setShapes] = useState(true);
  const [points,setPoints] = useState(true);
  const [selected,setSelected] = useState<string | null>(null);
  const cell = selected && repeaters.some(n=>n.nodeId===selected) ? cells.get(selected) : null;
  const selectRegion = useCallback((name:string) => {
    setSelected(null);
    if (name) { setShapes(true); setPoints(true); }
    setParams(() => {
      const next = new URLSearchParams(window.location.search);
      next.delete('areas');
      next.delete('traffic');
      if (name) next.set('region', name); else next.delete('region');
      return next;
    },{replace:true});
  },[setParams]);
  const filter = (nextRole:AreaRole,nextStatus:AreaStatus) => {
    setSelected(null);
    setPoints(true);
    setParams(()=>{
      // The address bar updates synchronously on rapid sequential changes.
      const next=new URLSearchParams(window.location.search);
      if(nextRole==='members') next.delete('areas'); else next.set('areas',nextRole);
      if(nextStatus==='all') next.delete('traffic'); else next.set('traffic',nextStatus);
      return next;
    },{replace:true});
  };
  const rows = cell ? regions.filter(r=>cell.regions[r.name]) : regions;
  const packets = region?.packetsTotal ?? regions.reduce((sum,r)=>sum+r.packetsTotal,0);
  return <div className="regions-page site-content">
    <SitePageHeader title="MeshCore regions" subtitle="Network"/>
    <section className="mesh-atlas mesh-regions">
      <aside className="atlas-rail">
        <header><h2>Regional activity</h2><time dateTime="2026-11-10">Archive · 10 November 2026</time></header>
        <label className="atlas-filter">Region
          <select className="site-select" aria-label="Filter by region" value={region?.name ?? ''} onChange={e=>selectRegion(e.target.value)}>
            <option value="">All regions</option>
            {regions.map(r=><option key={r.name} value={r.name}>{names[r.name] ?? r.name} · #{r.name}</option>)}
          </select>
        </label>
        <div className="atlas-filters">
          <label className="atlas-filter">Relay role
            <select className="site-select" aria-label="Relay role" value={role} onChange={e=>{
              filter(e.target.value as AreaRole,'all');
            }}>
              {Object.entries(roleOptions).filter(([key])=>!region||key!=='all').map(([key,label])=><option key={key} value={key}>{label}</option>)}
            </select>
          </label>
          <label className="atlas-filter">Traffic status
            <select className="site-select" aria-label="Traffic status" value={status} onChange={e=>{
              filter(role,e.target.value as AreaStatus);
            }}>
              {Object.entries(statusOptions).filter(([key])=>key!=='other'||role==='all').map(([key,label])=><option key={key} value={key}>{label}</option>)}
            </select>
          </label>
        </div>
        <div className="atlas-layers">
          <label><input type="checkbox" checked={shapes} onChange={e=>setShapes(e.target.checked)}/>Region shapes</label>
          <label><input type="checkbox" checked={points} onChange={e=>{setPoints(e.target.checked);setSelected(null)}}/>Relay areas</label>
        </div>
        <div className="atlas-stats">
          {cell ? <>
            <div><strong>{cell.scopedPackets.toLocaleString('en-GB')}</strong>Scoped packets</div>
            <div><strong>{cell.unscopedPackets7d.toLocaleString('en-GB')}</strong>Unscoped</div>
          </> : <>
            <div><strong>{packets.toLocaleString('en-GB')}</strong>{region?'Scope packets':'Named scope packets'}</div>
            <div><strong>{repeaters.length}</strong>Relay areas</div>
          </>}
        </div>
        {region && !region.footprint?.length && repeaters.length > 0 &&
          <small role="status">Too few nearby relays for an outline.</small>}
        {!repeaters.length && <span role="status">No areas match these filters.</span>}
        <div className="atlas-label"><span>{cell?.name ?? 'Regions'}</span><span>Packets</span></div>
        <div className="atlas-ranking">
          {!rows.length && <small>No named scope in this area</small>}
          {rows.map(r=><button type="button" key={r.name} aria-pressed={region===r} onClick={()=>selectRegion(region===r?'':r.name)}>
            <i style={{background:regionColor(r.name)}}/><span>{names[r.name] ?? r.name}<small>#{r.name} · {r.members.length} {r.members.length === 1 ? 'area' : 'areas'}</small></span>
            <b>{(cell?.regions[r.name] ?? r.packetsTotal).toLocaleString('en-GB')}</b>
          </button>)}
        </div>
        <small>Observed flood traffic · 2- and 3-byte relay IDs</small>
        {(cell||region||role!=='members'||status!=='all') && <button className="site-btn site-btn--ghost" type="button" onClick={()=>{
          if (cell) setSelected(null);
          else {selectRegion('');setShapes(true);setPoints(true)}
        }}>{cell?'Back to areas':'Reset filters'}</button>}
      </aside>
      <LazyMapBoundary className="regions-page__map" label="Regional repeater map">
        <RegionsMap regions={regions} repeaters={repeaters} shapesVisible={shapes} repeatersVisible={points}
          onCities={noCities} unattributed={[]} unattributedVisible={false} roleFilter="repeaters" statusFilter="all"
          regionFilter={region?.name ?? null} memberIds={null} selectedRegion={region?.name ?? null}
          selectedNodeId={selected} network="ukmesh-archive" privacyGeneration={1}
          onRegionSelect={selectRegion} onRepeaterSelect={setSelected}/>
      </LazyMapBoundary>
    </section>
  </div>;
}
