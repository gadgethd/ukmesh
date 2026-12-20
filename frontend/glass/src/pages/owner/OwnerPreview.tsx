import { useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'react-router';
import { OwnerPacketSharingSection, OwnerPublicFeedSection } from '../../components/owner/OwnerPortalSections.js';
import type { LastHopWindow } from '../../features/owner/model.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { coastline } from '../ukmesh/coastline.js';
import { OwnerPanel } from './OwnerPanelState.js';
import { OwnerPriority, RepeaterPicker } from './OwnerPriority.js';
import { OwnerSummary } from './OwnerSummary.js';
import { OwnerStatusFields } from './OwnerStatusFields.js';
import { OwnerReadingRegion } from './OwnerReadingRegion.js';
import { OwnerHeardNeighbors } from './OwnerHeardNeighbors.js';
import { LastHopStrengthChart, TELEMETRY_SERIES, TelemetryMiniChart, TelemetryStatCard, TrendBars, formatUptime } from './OwnerPortalCharts.js';
import { sites, peers, hourTotal, exampleStatus, exampleSignal } from './ownerExamples.js';
import './owner-preview.css';

const panelState = { error:null, hasData:true, onRetry:()=>{} };
const sharingState = { loading:false, saving:false, error:null };

function ExampleMap({site}: {site:typeof sites[number]}) {
  const x=(site.lon+6.9)*43, y=(56.3-site.lat)*70;
  return <svg className="owner-demo__map" viewBox={[x-88,y-52,176,104].join(' ')} role="img" aria-label={'Example direct sender links around '+site.name}>
    <path d={coastline} fill="var(--bg-hover)" stroke="var(--border-bright)" strokeWidth=".7" />
    {[[15,-23],[-30,-15],[-18,-4],[30,-9]].map(([dx,dy],i) =>
      <g key={i}>
        <path d={'M'+x+' '+y+'l'+dx+' '+dy} stroke="var(--accent)" strokeWidth=".65" strokeDasharray="2 1"/>
        <circle cx={x+dx} cy={y+dy} r="1.8" fill="var(--accent)"/>
        <text x={x+dx+(dx<0?-4:4)} y={y+dy+1.6} textAnchor={dx<0?'end':'start'}>{peers[i].name}</text>
      </g>)}
    <circle cx={x} cy={y} r="3" fill="var(--accent)" stroke="var(--text-primary)"/>
    <text x={x} y={y+11} textAnchor="middle">{site.name}</text>
  </svg>;
}

export default function OwnerPreview() {
  const [index, select] = useState(0);
  const site=sites[index];
  const [linkStep, setLinkStep] = useState<'closed' | 'device' | 'verify' | 'linked'>('closed');
  const linkButton = useRef<HTMLButtonElement>(null);
  const linkTitle = useRef<HTMLHeadingElement>(null);
  const closeLink = () => {
    setLinkStep('closed');
    linkButton.current?.focus();
  };
  useEffect(() => { if (linkStep === 'device') linkTitle.current?.focus(); }, [linkStep]);
  const [compare, setCompare] = useState<number[]>([]);
  const choose = (next: number) => { select(next); setCompare([]); };
  const [range,setRange]=useState<LastHopWindow>('7d');
  const {status,telemetry,uptime,adverts}=useMemo(()=>exampleStatus(index),[index]);
  const adverts24h = adverts.reduce((sum, point) => sum + point.adverts, 0);
  const samples=useMemo(()=>sites.map((node,i)=>({id:'example-'+i,name:node.name,points:exampleSignal(i,range)})),[range]);
  const comparison=useMemo(()=>compare.map(i=>samples[i]),[samples,compare]);
  const toggle=(i:number)=>{
    const current=compare.length?compare:[index];
    const next=compare.includes(i)?compare.filter(j=>i!==j):[...new Set([...current,i])];
    if(next.length===1) select(next[0]);
    setCompare(next);
  };
  useEffect(()=>{ window.scrollTo(0,0); },[]);
  return <>
    <SitePageHeader title="Repeater owner dashboard" subtitle="Read-only preview"/>
    <div className="site-content site-prose site-prose--wide owner-field owner-demo">
      <div className="owner-demo__banner">
        <strong><NavigationIcon name="lock"/>Read-only preview</strong>
        <Link className="site-btn site-btn--ghost" to="/login">Exit preview</Link>
      </div>
      <section className="prose-section owner-field__overview" id="owner-overview">
        <OwnerPriority preview name={site.name} report={'2026-12-13T' + site.lastHeard + ':00Z'}
          alerts={[{level:'info', message:'Wi-Fi reconnected after an interruption.'}]}
          change={<div className="owner-change">{hourTotal(site.counts)} receptions · 15:30–16:30 UTC</div>}/>
        <div className="owner-commands">
          <RepeaterPicker selected={index} names={sites.map(node=>node.name)} onSelect={choose}/>
          <button type="button" ref={linkButton} className="site-btn site-btn--primary"
            aria-expanded={linkStep !== 'closed'} onClick={() => linkStep === 'closed' ? setLinkStep('device') : closeLink()}>
            Try linking
          </button>
          <p>Names, locations, last reports and receptions come from the DEV archive. Other readings, alerts and settings are examples.</p>
        </div>
        {linkStep !== 'closed' && <section className="owner-link-repeater owner-link-example" aria-labelledby="example-link-title">
          <div className="owner-head">
            <h3 id="example-link-title" ref={linkTitle} tabIndex={-1}>Link a repeater</h3>
            <button type="button" className="site-btn site-btn--ghost" onClick={closeLink}>Close</button>
          </div>
          <div role="status">
            {linkStep === 'device' && <p>Try linking an example repeater. This preview uses no USB connection and saves nothing to your account.</p>}
            {linkStep === 'verify' && <p>Example repeater connected. Your own device would now sign a challenge to verify that you control it.</p>}
            {linkStep === 'linked' && <p><strong>Example repeater linked</strong> · Awaiting first report</p>}
          </div>
          <div className="owner-head__actions">
            {linkStep === 'device' && <button type="button" className="site-btn site-btn--primary" onClick={() => setLinkStep('verify')}>Connect example repeater</button>}
            {linkStep === 'verify' && <button type="button" className="site-btn site-btn--primary" onClick={() => setLinkStep('linked')}>Verify and link example</button>}
            <Link className="site-btn site-btn--ghost" to="/login?view=link-repeater">Sign in to link your repeater</Link>
          </div>
        </section>}
        <details className="owner-disclosure owner-manage">
          <summary>My repeaters ({sites.length})<span>Select a radio or use + to compare signals</span></summary>
          <div role="group" aria-label="Preview repeaters">
            <h2>Active at archive time ({sites.length})</h2>
            <div className="owner-node-identities">
              {sites.map((node,i) => <article key={node.name}
                className={'owner-node-identity'+(i===index?' owner-node-identity--selected':'')+(compare.includes(i)?' owner-node-identity--comparing':'')}>
                <button type="button" className={'owner-node-identity__compare'+(compare.includes(i)?' owner-node-identity__compare--active':'')}
                  aria-pressed={compare.includes(i)} aria-label={'Compare RX strength for '+node.name} onClick={()=>toggle(i)}>{compare.includes(i)?'✓':'+'}</button>
                <div className="owner-node-identity__head">
                  <button type="button" className="owner-node-identity__view" aria-pressed={i===index}
                    onClick={()=>choose(i)}>{node.name}</button>
                  <span>Active</span>
                </div>
                <div className="owner-key">
                  <span>Last seen {node.lastHeard} UTC</span>
                  <button disabled>Remove</button>
                </div>
                <details>
                  <summary>Example {i+1} · 1 key</summary>
                  <p>Public key hidden in preview.</p>
                </details>
                <p>{hourTotal(node.counts)} receptions in the archive hour</p>
              </article>)}
            </div>
          </div>
        </details>
        <details className="owner-disclosure owner-share">
          <summary>Access and sharing<span>Read-only examples</span></summary>
          <fieldset id="owner-access" disabled>
            <legend className="ui-visually-hidden">Access and sharing examples</legend>
            <p>Read-only examples. No packets are shared from this preview.</p>
            <OwnerPacketSharingSection {...sharingState} onDestination={()=>{}} selectedDestinationIds={[]}
              settings={{nodeId:'',featureEnabled:true,enabled:false,destinations:[{id:'example',name:'Example community network',websiteUrl:null,description:null,configured:true,selected:false,lastForwardedAt:null}]}}/>
            <OwnerPublicFeedSection {...sharingState} onEnabled={()=>{}}
              settings={{featureEnabled:true,configured:true,brokerUrl:'mqtts://example.invalid',enabled:false,nodeCount:3,eligible:true,recentPacketCount:37,topicFilters:['public/+/+/packets'],lastForwardedAt:null}}/>
          </fieldset>
        </details>
        <details className="owner-disclosure">
          <summary>Network summary<span>{peers.length} example senders · 3 viable links · {adverts24h.toLocaleString('en-GB')} adverts in 24h</span></summary>
          <OwnerSummary metrics={[
            ['Repeater',site.name],['Last Seen',site.lastHeard+' UTC'],['Network','UK Mesh'],['IATA',['SOU','CBG','ESH'][index]],
            ['Adverts', 2032+index*121],['Direct Senders (24h)',peers.length],['Viable Links',3],
            ['Strongest Link',peers[0].name],['Best Path Loss',peers[0].loss+' dB'],
            ['Adverts (24h)',adverts24h],
            ['Packets Sent (24h)',peers.reduce((sum,p)=>sum+p.sent,0)],['Packets Received (24h)',peers.reduce((sum,p)=>sum+p.received,0)],
          ]}/>
        </details>
      </section>
      <section className="owner-panel owner-telemetry-panel" id="owner-links">
        <div className="owner-panel__head"><div><h2>Node Telemetry</h2><p>{site.name} · Example readings over 24 hours</p></div></div>
        <div className="owner-telemetry-strip">
          {TELEMETRY_SERIES.map(({key,...props})=><TelemetryMiniChart key={key} {...props} points={telemetry} metric={key}/>)}
          <TelemetryStatCard title="Uptime" value={formatUptime(uptime)} meta={uptime+'s reported'}/>
          {/* Empty node IDs bypass both reading and writing chart preference cookies. */}
          <LastHopStrengthChart key={index} nodeId="" points={samples[index].points} compareSeries={comparison}
            timeWindow={range} onTimeWindowChange={setRange}/>
        </div>
      </section>
      <section className="owner-panel owner-status-panel">
        <div className="owner-panel__head"><h2>Node status</h2><span className="owner-status-panel__sample">Example · 16:30 UTC</span></div>
        <OwnerStatusFields status={status}/>
      </section>
      <div className="owner-dashboard-grid owner-visuals">
        <OwnerPanel className="prose-section owner-panel owner-panel--map" label="Direct Sender Map" description="Example links" {...panelState}>
          <ExampleMap site={site}/>
        </OwnerPanel>
        <OwnerPanel className="prose-section owner-panel owner-panel--trend" label="Advert Trend" description="Example hourly counts" {...panelState}>
          <TrendBars points={adverts}/>
        </OwnerPanel>
      </div>
      <details className="owner-disclosure owner-reports">
        <summary>Links, neighbours and packets<span>{peers.length} RF links · {peers.length} example packets</span></summary>
        <div className="owner-dashboard-grid" id="owner-activity">
          {['RF Link Health','Direct Senders','Nodes that heard this repeater'].map((label,i)=>
            <OwnerPanel key={label} className={'prose-section owner-panel owner-panel--'+(i?'senders':'links')} label={label} {...panelState}>
              <OwnerReadingRegion className="owner-list" label={label}>
                {peers.map((peer,j)=><article key={peer.id} className="owner-list__row">
                  <div className="owner-list__primary"><strong>{peer.name}</strong><span>Example · {peer.id}</span></div>
                  <div className="owner-list__metrics">
                    {i===0 ? <><span>{j===3?'Marginal':'Viable'}</span><span>{peer.loss} dB</span><span>{peer.sent}/{peer.received}</span><span>{peer.sent+peer.received} obs</span></> :
                      <><span>{i===1?peer.received:peer.sent} / 24h</span>
                        {i===2&&<><span>{peer.sent*7} / 7d</span><span>0 hops</span></>}
                        <span>{peer.last_seen_at.slice(11,16)} UTC</span></>}
                  </div>
                </article>)}
              </OwnerReadingRegion>
            </OwnerPanel>)}
          <OwnerPanel className="prose-section owner-panel owner-panel--neighbors" label="Heard neighbours" description="Example neighbours, most recent first" {...panelState}>
            <OwnerHeardNeighbors neighbors={peers} source="reported" referenceTime={Date.parse(peers[0].sampled_at)}/>
          </OwnerPanel>
          <OwnerPanel className="prose-section owner-panel owner-panel--packets" label="Live Packets Received By Repeater" description="Example packets only" {...panelState}>
            <OwnerReadingRegion className="owner-packets" label="Live packets">{peers.map((peer,i)=><article key={peer.id} className="owner-packet">
              <div className="owner-packet__head"><strong>{i%2?'Advert':'Channel message'}</strong><span>{peer.last_seen_at.slice(11,16)} UTC</span></div>
              <div className="owner-packet__meta"><span>From: {peer.name}</span><span>Sender: {peer.id}</span><span>Hops: 0</span><span>Route: Flood</span></div>
              {i%2===0&&<p className="owner-packet__body">Example signal check from {peer.name}.</p>}
            </article>)}</OwnerReadingRegion>
          </OwnerPanel>
        </div>
      </details>
    </div>
  </>;
}
