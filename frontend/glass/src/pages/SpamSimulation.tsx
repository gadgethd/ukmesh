import { lazy, useState } from 'react';
import { LazyMapBoundary } from '../components/Map/LazyMapBoundary.js';
import { useSearchParams } from 'react-router';

const SimulationMap = lazy(() => import('./SimulationMap.js').then(module => ({ default: module.SimulationMap })));

// Local UI examples only. No incident IDs, names, API calls, sockets or persisted state.
const examples=[
  {zone:'Area A',confidence:90,variants:3,volume:[1,2,1,3,4,5],reason:'Repeated links appeared under three different names.'},
  {zone:'Area B',confidence:38,variants:2,volume:[1,0,1,1,0,2],reason:'Similar wording appeared twice. This could be an ordinary conversation.'},
];
export function SpamSimulation({showLow}:{showLow:boolean}){
  const [selection,select]=useState(0);
  const [params, setParams] = useSearchParams();
  const visible = params.get('example') === 'incident';
  function toggleExample() {
    const next = new URLSearchParams(params);
    if (visible) next.delete('example');
    else next.set('example', 'incident');
    select(0);
    setParams(next, { replace: true, preventScrollReset: true });
  }
  const areas=showLow?examples:examples.slice(0,1);
  const active=showLow?selection:0;
  const record=areas[active];
  const total=record.volume.reduce((n,v)=>n+v,0);
  return <section className="analysis-archive scenario" aria-label="Spam Watch example">
    <header className="analysis-head">
      {visible ? <h2>Example · Simulated incident</h2> : <span>What does an incident look like?</span>}
      <button className="site-btn site-btn--ghost" type="button" aria-expanded={visible} onClick={toggleExample}>
        {visible ? 'Hide example' : 'View example'}</button>
    </header>
    {visible && <div className="analysis-split">
      <LazyMapBoundary className="scenario-map" label="Simulated incident map">
        <SimulationMap showLow={showLow} active={active} select={select}/>
      </LazyMapBoundary>
      <div className="analysis-panel">
        <div className="analysis-head scenario-heading">
          {showLow && <div className="analysis-switch" role="group" aria-label="Simulated areas">
            {areas.map((a,i)=><button type="button" key={a.zone} aria-pressed={i===active} onClick={()=>select(i)}>{a.zone}</button>)}
          </div>}
          <span className="scenario-badge">Example</span>
        </div>
        <div aria-live="polite">
          <h3>{record.zone} · {record.confidence}% confidence</h3>
          <p>{record.reason}</p>
          <dl className="scenario-values">
            <div><dt>Messages</dt><dd>{total}</dd></div>
            <div><dt>Sender names</dt><dd>{record.variants}</dd></div>
            <div><dt>Channel</dt><dd>Public</dd></div>
          </dl>
          <h4 id="scenario-timeline">Message timeline · 30 min</h4>
          <ol aria-labelledby="scenario-timeline">
            {record.volume.map((count,i)=><li key={i}><span>{5*i}–{5*i+5} min</span>
              <span><i style={{width:20*count+'%'}}/></span><b>{count}</b></li>)}
          </ol>
          <p className="analysis-note">The shaded areas are fictional. No real report was filed.</p>
        </div>
      </div>
    </div>}
  </section>;
}
