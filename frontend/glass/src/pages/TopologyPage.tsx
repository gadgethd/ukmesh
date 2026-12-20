import { lazy, useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useNavigate } from 'react-router';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { useDirectoryRows } from './shared/useDirectoryRows.js';
import {
  archiveDate, minimumEachWay, minimumPackets, observed, pairEvidence, repeaterId, repeaterSlug,
} from './ukmesh/archivedTopology.js';
import './network-intelligence.css';
import './network-view.css';
import './topology-directory.css';

const TopologyMap = lazy(() => import('../components/Map/TopologyMap.js').then(module => ({ default: module.TopologyMap })));
const isolated = new Set<string>();
const { nodes, links, adjacency, bridges, hubs, onlyBridges } = observed;
const dateLabel = new Date(archiveDate).toLocaleDateString('en-GB', { dateStyle: 'long', timeZone: 'UTC' });
const prefix = '#repeater-';
const format = new Intl.NumberFormat('en-GB').format;
const selectedId = (hash: string) => hash.startsWith(prefix) ? repeaterId(hash.slice(prefix.length)) : null;
type Station = typeof nodes[number];

function LinkEvidence({ from, to }: { from: string; to: string }) {
  const pair = pairEvidence(from, to);
  if (!pair) return null;
  return <>
    <b>{format(pair.total)}<span className="ui-visually-hidden"> distinct packets</span></b>
    <span className="pair-evidence">
      <span>Out <b>{format(pair.out)}</b></span>
      <span>In <b>{format(pair.incoming)}</b></span>
      {pair.ambiguous > 0 && <span>Both paths <b>{format(pair.ambiguous)}</b></span>}
      <span className="pair-class" data-limited={!pair.reciprocal}>
        {pair.reciprocal ? minimumEachWay + '+ each way' : 'Under ' + minimumEachWay + ' one way'}
      </span>
    </span>
  </>;
}

function EvidenceNote() {
  return <details className="topology-method">
    <summary>How links are counted</summary>
    <p>A link needs {minimumPackets} distinct packets with the two repeaters next to each other on a flood path.
      Only unambiguous three-byte hops count. Positions are approximate.</p>
    <p>Out and In are relative to the selected repeater. Repeat receptions count once.
      A packet recorded in both directions counts once under Both paths and only towards the total.</p>
    <p>A bridge in this sample connects groups that would otherwise be separate in the recorded paths.
      Other routes may exist. These counts cannot predict an outage or measure delivery rates.</p>
  </details>;
}

type DirectoryProps = {
  selected: Station | null;
  rows: Station[];
  restore: string | null;
  bridgesOnly: boolean;
  setBridgesOnly: (value: boolean) => void;
  query: string;
  setQuery: (value: string) => void;
};

function Directory({ selected, rows, restore, bridgesOnly, setBridgesOnly, query, setQuery }: DirectoryProps) {
  const { hash, key } = useLocation();
  const unavailable = hash.startsWith(prefix) && !selected;
  const [anchor, setAnchor] = useState(() => Math.max(0, rows.findIndex(n => n.nodeId === restore)));
  const heading = useRef<HTMLHeadingElement>(null);
  const { list: ranking, perPage: pageSize } = useDirectoryRows(12);
  const restored = useRef<HTMLAnchorElement>(null);
  const paging = useRef(false);
  const start = Math.floor(anchor / pageSize) * pageSize;
  const end = Math.min(start + pageSize, rows.length);
  const resetResults = () => {
    setAnchor(0);
    ranking.current?.scrollTo({top: 0});
  };

  // A visit has its own page. Back restores the row even after the search
  // has been discarded on reload. The search never goes into browser history.
  useLayoutEffect(() => {
    const target = restored.current ?? heading.current;
    if (!target) return;
    target.focus({ preventScroll: true });
    // History traversal can restore the old scroll position after the layout
    // effect, particularly when a phone is returning to a filtered list.
    const frame = requestAnimationFrame(() => {
      if (document.activeElement === target) target.scrollIntoView({ block: 'nearest' });
    });
    return () => cancelAnimationFrame(frame);
  }, []);
  useLayoutEffect(() => {
    if (!paging.current) return;
    paging.current = false;
    ranking.current?.querySelector('a')?.focus();
  }, [start, ranking]);

  return <aside className="atlas-rail topology-directory" aria-label="Repeater links">
    <header>
      <h2>Repeater links</h2>
      <time dateTime={archiveDate}>Archive · {dateLabel}</time>
    </header>
    {unavailable && <p role="status">This link is unavailable in the current archive.</p>}
    {selected ? <>
      <Link className="site-btn site-btn--ghost" to="/topology" state={{ restore: repeaterSlug(selected.nodeId) }}>
        {bridgesOnly ? 'Back to bridges' : query ? 'Back to results' : 'Show all repeaters'}
      </Link>
      <div className="topology-selected">
        <h3 tabIndex={-1} ref={heading}>{selected.name}</h3>
        <small>{selected.degree} {selected.degree === 1 ? 'neighbour' : 'neighbours'}
          {' · '}{selected.reciprocalLinks} with {minimumEachWay}+ each way
          {bridges.has(selected.nodeId) && <span> · Bridge in this sample</span>}</small>
      </div>
    </> : <>
      <div className="atlas-stats">
        <div><strong>{format(hubs.length)}</strong>Repeaters</div>
        <div><strong>{format(links.length)}</strong>Links</div>
        <div><strong>{format(bridges.size)}</strong>Bridges in sample</div>
      </div>
      <div className="atlas-modes" role="group" aria-label="List repeaters">
        <button type="button" aria-pressed={!bridgesOnly} onClick={() => {resetResults(); setBridgesOnly(false);}}>All repeaters</button>
        <button type="button" aria-pressed={bridgesOnly} onClick={() => {resetResults(); setBridgesOnly(true);}}>Bridges</button>
      </div>
      <input type="search" aria-label="Find a repeater" placeholder="Find a repeater" className="atlas-search"
        autoComplete="off" value={query} onChange={event => {resetResults(); setQuery(event.target.value);}}/>
    </>}
    <div className="atlas-label">
      <span>{selected ? 'Connected repeater' : 'Repeater'}</span>
      {!selected && <span>{minimumEachWay}+ each way</span>}
      <span>{selected ? 'Packets' : 'Links'}</span>
    </div>
    <div className="atlas-ranking" ref={ranking}>
      {!rows.length && <small role="status">No matching repeaters in this list.</small>}
      {rows.slice(start, end).map(n => {
        const slug = repeaterSlug(n.nodeId);
        const bridge = bridges.has(n.nodeId);
        if (!slug) return null;
        return <Link key={slug} className="topology-result" to={{ hash: prefix + slug }}
          state={{ topologyParent: key, bridgesOnly }} ref={n.nodeId === restore ? restored : null}>
          <i aria-hidden="true" className={bridge ? 'is-bridge' : ''}/>
          <span>{n.name}{bridge && <span className="ui-visually-hidden"> · Bridge in this sample</span>}</span>
          {selected ? <LinkEvidence from={selected.nodeId} to={n.nodeId}/> : <>
            <span className="link-reciprocal">{format(n.reciprocalLinks)}
              <span className="ui-visually-hidden"> links with {minimumEachWay}+ packets each way</span>
            </span>
            <b>{format(n.degree)}<span className="ui-visually-hidden"> links in total</span></b>
          </>}
        </Link>;
      })}
    </div>
    {rows.length > 0 && <div className="topology-paging">
      <span role="status">{start + 1}–{end} of {format(rows.length)}</span>
      {rows.length > pageSize && <>
        <button type="button" disabled={!start} aria-label="Previous results"
          onClick={() => { paging.current = true; setAnchor(start - pageSize); }}>‹</button>
        <button type="button" disabled={end === rows.length} aria-label="Next results"
          onClick={() => { paging.current = true; setAnchor(end); }}>›</button>
      </>}
    </div>}
    <small>{minimumPackets}+ distinct packets per link · Approximate positions</small>
    <EvidenceNote/>
  </aside>;
}

export function TopologyPage() {
  const location = useLocation();
  const navigate = useNavigate();
  const previous = useRef(location);
  const [bridgesOnly, setBridgesOnly] = useState(location.state?.bridgesOnly === true);
  const [query, setQuery] = useState('');
  const selected = selectedId(location.hash);
  const node = selected === null ? null : nodes[Number(selected)];
  const peers = node ? adjacency[Number(selected)] : null;
  const term = query.trim().toLocaleLowerCase('en-GB');
  const rows = peers ? [...peers].sort((a,b) => b[1]-a[1]).map(([id]) => nodes[id]) :
    (bridgesOnly ? onlyBridges : hubs).filter(n => !term || n.name.toLocaleLowerCase('en-GB').includes(term));

  const restore = previous.current.state?.topologyParent === location.key
    ? selectedId(previous.current.hash) : repeaterId(location.state?.restore ?? null);
  useLayoutEffect(() => { previous.current = location; }, [location]);

  // A list filter does not change the sample used by the map or its bridge badges.
  const visible = useMemo(() => {
    if (!peers) return { nodes: hubs, links };
    return {
      nodes: nodes.filter(site => site.nodeId === selected || peers.has(Number(site.nodeId))),
      links: links.filter(edge => edge.source === selected || edge.target === selected),
    };
  }, [peers, selected]);
  const choose = useCallback((id: string) => {
    const slug = repeaterSlug(id);
    if (slug && id !== selected) navigate({ hash: prefix + slug }, { state: { topologyParent: location.key, bridgesOnly } });
  }, [bridgesOnly, location.key, navigate, selected]);

  return <div className="topology-page site-content">
    <SitePageHeader title="Repeater topology" subtitle="Network"/>
    <section className="mesh-atlas mesh-topology">
      <LazyMapBoundary className="topology-page__map" label="Geographic repeater topology">
        <TopologyMap region="archive" nodes={visible.nodes} links={visible.links} selectedNodeId={selected} bridgeNodeIds={bridges}
          isolatedNodeIds={isolated} strongOnly={false} network="ukmesh-archive" privacyGeneration={1} onNodeSelect={choose}/>
      </LazyMapBoundary>
      <Directory key={location.key} selected={node} rows={rows} restore={restore} bridgesOnly={bridgesOnly}
        setBridgesOnly={setBridgesOnly} query={query} setQuery={setQuery}/>
    </section>
  </div>;
}
