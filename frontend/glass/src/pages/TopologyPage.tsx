import { lazy, useMemo, useState } from 'react';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { nodes, adjacency, links, bridges } from './ukmesh/archivedTopology.js';
import './network-intelligence.css';
import './network-view.css';

const TopologyMap = lazy(() => import('../components/Map/TopologyMap.js').then(module => ({ default: module.TopologyMap })));
const hubs = [...nodes].sort((a,b)=>b.degree-a.degree || b.observations-a.observations);
const onlyBridges = hubs.filter(n=>bridges.has(n.nodeId));
const isolated = new Set<string>();
const bridgeLinks = links.filter(edge=>bridges.has(edge.source)||bridges.has(edge.target));
const bridgeNetwork = new Set(bridgeLinks.flatMap(edge=>[edge.source,edge.target]));
const bridgeNodes = nodes.filter(site=>bridgeNetwork.has(site.nodeId));
export function TopologyPage() {
  const [selected,setSelected] = useState<string|null>(null);
  const [mode,setMode] = useState('hubs');
  const node = selected===null ? null : nodes[Number(selected)];
  const peers = node ? adjacency[Number(selected)] : null;
  const rows = peers ? [...peers].sort((a,b)=>b[1]-a[1]).map(([id])=>nodes[id]!) : mode==='bridges'?onlyBridges:hubs;
  const visible = useMemo(()=>{
    if (!peers) return mode==='bridges' ? {nodes:bridgeNodes,links:bridgeLinks} : {nodes,links};
    return {
      nodes:nodes.filter(site=>site.nodeId===selected||peers.has(Number(site.nodeId))),
      links:links.filter(edge=>edge.source===selected||edge.target===selected),
    };
  },[peers,selected,mode]);
  return <div className="topology-page site-content">
    <SitePageHeader title="Repeater topology" subtitle="Network"/>
    <section className="mesh-atlas mesh-topology">
      <LazyMapBoundary className="topology-page__map" label="Geographic repeater topology">
        <TopologyMap region="archive" nodes={visible.nodes} links={visible.links} selectedNodeId={selected} bridgeNodeIds={bridges}
          isolatedNodeIds={isolated} strongOnly network="ukmesh-archive" privacyGeneration={1} onNodeSelect={setSelected}/>
      </LazyMapBoundary>
      <aside className="atlas-rail">
        <header><h2>Repeater links</h2><time dateTime="2026-11-10">Archive · 10 November 2026</time></header>
        <div className="atlas-stats">
          <div><strong>{visible.nodes.length}</strong>Repeaters</div>
          <div><strong>{visible.links.length}</strong>Links</div>
          <div><strong>{visible.nodes.filter(n=>bridges.has(n.nodeId)).length}</strong>Bridges</div>
        </div>
        {node ? <>
          <button type="button" className="site-btn site-btn--ghost" onClick={()=>setSelected(null)}>{mode==='bridges'?'Back to bridges':'Show all repeaters'}</button>
          <h3>{node.name}</h3>
        </> : <div className="atlas-modes">
          <button type="button" aria-pressed={mode==='hubs'} onClick={()=>setMode('hubs')}>Top hubs</button>
          <button type="button" aria-pressed={mode==='bridges'} onClick={()=>setMode('bridges')}>Bridges</button>
        </div>}
        <div className="atlas-label"><span>{node?'Connected repeater':'Repeater'}</span><span>{node?'Packets':'Links'}</span></div>
        <div className="atlas-ranking" key={selected??mode}>
          {rows.map(n=><button key={n.nodeId} type="button" onClick={()=>setSelected(n.nodeId)}>
            <i className={bridges.has(n.nodeId)?'is-bridge':''}/><span>{n.name}</span>
            <b>{(peers?.get(Number(n.nodeId))??n.degree).toLocaleString('en-GB')}</b>
          </button>)}
        </div>
        <small>3-byte paths · 4+ packets per link · Approximate positions</small>
      </aside>
    </section>
  </div>;
}
