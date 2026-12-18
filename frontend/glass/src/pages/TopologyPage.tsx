import { lazy, useMemo, useState } from 'react';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { observed } from './ukmesh/archivedTopology.js';
import './network-intelligence.css';
import './network-view.css';

const TopologyMap = lazy(() => import('../components/Map/TopologyMap.js').then(module => ({ default: module.TopologyMap })));
const isolated = new Set<string>();

export function TopologyPage() {
  const [selected, setSelected] = useState<string | null>(null);
  const [mode, setMode] = useState('hubs');
  const [query, setQuery] = useState('');
  const { nodes, links, adjacency, bridges, directions, hubs, onlyBridges } = observed;
  const node = selected === null ? null : nodes[Number(selected)];
  const peers = node ? adjacency[Number(selected)] : null;
  const list = peers ? [...peers].sort((a,b) => b[1]-a[1]).map(([id]) => nodes[id]) :
    mode === 'bridges' ? onlyBridges : hubs;
  const term = query.trim().toLocaleLowerCase('en-GB');
  const rows = !peers && term ? list.filter(n => n.name.toLocaleLowerCase('en-GB').includes(term)) : list;
  const visible = useMemo(() => {
    if (!peers) return mode === 'bridges' ? observed.bridgeNetwork : { nodes: hubs, links };
    return {
      nodes: nodes.filter(site => site.nodeId === selected || peers.has(Number(site.nodeId))),
      links: links.filter(edge => edge.source === selected || edge.target === selected),
    };
  }, [hubs, links, mode, nodes, peers, selected]);
  return <div className="topology-page site-content">
    <SitePageHeader title="Repeater topology" subtitle="Network"/>
    <section className="mesh-atlas mesh-topology">
      <LazyMapBoundary className="topology-page__map" label="Geographic repeater topology">
        <TopologyMap region="archive" nodes={visible.nodes} links={visible.links} selectedNodeId={selected} bridgeNodeIds={bridges}
          isolatedNodeIds={isolated} strongOnly={false} network="ukmesh-archive" privacyGeneration={1} onNodeSelect={setSelected}/>
      </LazyMapBoundary>
      <aside className="atlas-rail">
        <header><h2>Repeater links</h2><time dateTime="2026-11-10">Archive · 10 November 2026</time></header>
        <div className="atlas-stats">
          <div><strong>{visible.nodes.length}</strong>Repeaters</div>
          <div><strong>{visible.links.length}</strong>Links</div>
          <div><strong>{visible.nodes.filter(n => bridges.has(n.nodeId)).length}</strong>Bridges</div>
        </div>
        {node ? <>
          <button type="button" className="site-btn site-btn--ghost" onClick={() => setSelected(null)}>{mode === 'bridges' ? 'Back to bridges' : 'Show all repeaters'}</button>
          <h3>{node.name}</h3>
        </> : <>
          <div className="atlas-modes">
            <button type="button" aria-pressed={mode === 'hubs'} onClick={() => setMode('hubs')}>Top hubs</button>
            <button type="button" aria-pressed={mode === 'bridges'} onClick={() => setMode('bridges')}>Bridges</button>
          </div>
          <input type="search" aria-label="Find a repeater" placeholder="Find a repeater" className="atlas-search"
            value={query} onChange={event => setQuery(event.target.value)}/>
        </>}
        <div className="atlas-label"><span>{node ? 'Connected repeater' : 'Repeater'}</span><span>{node ? 'Packets' : 'Links'}</span></div>
        <div className="atlas-ranking" key={selected ?? mode}>
          {!rows.length && <small role="status">No matching repeaters in this view.</small>}
          {rows.map(n => {
            const out = node && (directions[Number(node.nodeId)].get(Number(n.nodeId)) ?? 0);
            const incoming = node && (directions[Number(n.nodeId)].get(Number(node.nodeId)) ?? 0);
            return <button key={n.nodeId} type="button" onClick={() => setSelected(n.nodeId)}>
              <i className={bridges.has(n.nodeId) ? 'is-bridge' : ''}/>
              <span>{n.name}{node && <small>Out {out} · In {incoming}</small>}</span>
              <b>{(peers?.get(Number(n.nodeId)) ?? n.degree).toLocaleString('en-GB')}</b>
            </button>;
          })}
        </div>
        <small>Adjacent 3-byte flood hops · 4+ packets per link · Approximate positions</small>
      </aside>
    </section>
  </div>;
}
