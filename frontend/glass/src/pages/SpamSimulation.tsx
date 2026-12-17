import { useEffect, useId, useRef, useState } from 'react';
import { coastline } from './ukmesh/coastline.js';

// Local UI examples only. No incident IDs, names, API calls, sockets or persisted state.
const examples=[
  {zone:'Area A',x:231,y:194,confidence:90,variants:3,volume:[1,2,1,3,4,5],reason:'Repeated links appeared under three different names.'},
  {zone:'Area B',x:145,y:287,confidence:38,variants:2,volume:[1,0,1,1,0,2],reason:'Similar wording appeared twice. This could be an ordinary conversation.'},
];
const towns=[
  {name:'Newcastle',x:228,y:94},{name:'Liverpool',x:167,y:204},{name:'Norwich',x:353,y:256},
  {name:'Cardiff',x:160,y:341},{name:'London',x:292,y:336},{name:'Plymouth',x:119,y:413},
];
const centre={x:207,y:240,scale:1};
const clamp=(value:number,min:number,max:number)=>Math.max(min,Math.min(max,value));

function ExampleMap({areas,active,onSelect}:{
  areas:typeof examples; active:number; onSelect:(index:number)=>void;
}){
  const paper=useId();
  const [view, setView]=useState(centre);
  const drag=useRef<{x:number;y:number;startX:number;startY:number;factor:number}|null>(null);
  useEffect(()=>{
    setView(v=>v.scale>1 ? {...v,x:examples[active].x,y:examples[active].y}:centre);
  },[active]);
  const zoom=(amount:number)=>setView(v=>{
    const scale=clamp(v.scale*amount,1,4);
    return scale===1 ? centre : {x:areas[active].x,y:areas[active].y,scale};
  });
  const pan=(x:number,y:number)=>setView(v=>({...v,x:clamp(x,28,382),y:clamp(y,35,440)}));

  const w=520/view.scale,h=365/view.scale;
  return <div className="scenario-map">
    <svg viewBox={[view.x-w/2,view.y-h/2,w,h].join(' ')} preserveAspectRatio="xMidYMid slice"
      role="group" tabIndex={0} aria-label="Simulated reception areas. Pan with arrow keys and zoom with plus or minus."
      onKeyDown={e=>{
        if(!['ArrowUp','ArrowDown','ArrowLeft','ArrowRight','+','=','-','Home'].includes(e.key))return;
        e.preventDefault();
        if(e.key==='Home')setView(centre);
        else if(e.key==='+'||e.key==='=')zoom(1.5);
        else if(e.key==='-')zoom(1/1.5);
        else pan(view.x+Number(e.key==='ArrowRight')*w/8-Number(e.key==='ArrowLeft')*w/8,
          view.y+Number(e.key==='ArrowDown')*h/8-Number(e.key==='ArrowUp')*h/8);
      }}
      onPointerDown={e=>{
        if(e.button!==0||!e.isPrimary||(e.target as Element).closest('[role=button]'))return;
        const box=e.currentTarget.getBoundingClientRect();
        drag.current={x:e.clientX,y:e.clientY,startX:view.x,startY:view.y,factor:Math.min(w/box.width,h/box.height)};
        e.currentTarget.setPointerCapture(e.pointerId);
      }}
      onPointerMove={e=>{
        const d=drag.current;
        if(!d||!e.currentTarget.hasPointerCapture(e.pointerId))return;
        pan(d.startX-(e.clientX-d.x)*d.factor,d.startY-(e.clientY-d.y)*d.factor);
      }}
      onLostPointerCapture={()=>{drag.current=null}}>
      <defs><pattern id={paper} width="32" height="32" patternUnits="userSpaceOnUse">
        <path d="M32 0 H0 V32" fill="none" stroke="#85d9fa" opacity=".11" strokeWidth=".7"/>
      </pattern></defs>
      <path d={coastline} fill="#173949" stroke="#55839a" strokeWidth="1.2" vectorEffect="non-scaling-stroke"/>
      <rect x="-500" y="-500" width="1600" height="1600" fill={'url(#'+paper+')'}/>
      {towns.map(t=><g key={t.name} transform={'translate('+t.x+' '+t.y+') scale('+1/view.scale+')'} aria-hidden="true">
        <circle r="2" fill="#acceda"/>
        <text textAnchor={t.x<210?'end':'start'} x={t.x<210?-6:6} y="4">{t.name}</text>
      </g>)}
      {areas.map((a,i)=><g key={a.zone} transform={'translate('+a.x+' '+a.y+')'} tabIndex={0}
        role="button" aria-label={a.zone+' simulated report'} aria-pressed={i===active}
        onClick={()=>onSelect(i)} onKeyDown={e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();onSelect(i)}}}>
        <circle r="32" stroke="currentColor" fill="currentColor" fillOpacity=".19" strokeWidth="1.8"
          strokeDasharray={i===active?'none':'5 4'} vectorEffect="non-scaling-stroke"/>
        <g transform={'scale('+1/view.scale+')'}>
          <circle r="8" fill="currentColor" stroke="#fff" strokeWidth="1.4"/>
          <rect x="15" y="-13" width="64" height="26" rx="5" fill="currentColor"/>
          <text className="scenario-pin" x="47" y="5" textAnchor="middle">{a.zone}</text>
        </g>
      </g>)}
    </svg>
    <div className="scenario-tools" role="group" aria-label="Simulation map controls">
      <button type="button" aria-label="Zoom in" disabled={view.scale>=4} onClick={()=>zoom(1.5)}>+</button>
      <button type="button" aria-label="Zoom out" disabled={view.scale<=1} onClick={()=>zoom(1/1.5)}>−</button>
      <button type="button" aria-label="Reset map" onClick={()=>setView(centre)}>Reset</button>
    </div>
    <span className="scenario-watermark">Simulated areas</span>
  </div>;
}

export function SpamSimulation({showLow}:{showLow:boolean}){
  const [selection,select]=useState(0);
  const [visible,setVisible]=useState(true);
  const areas=showLow?examples:examples.slice(0,1);
  const active=showLow?selection:0;
  const record=areas[active];
  const total=record.volume.reduce((n,v)=>n+v,0);
  return <section className="analysis-archive scenario" aria-label="Spam Watch simulation">
    <header className="analysis-head">
      <div><span className="analysis-kicker">Simulation · Example data only</span>
        <h2>Simulated active incident</h2></div>
      <button className="site-btn site-btn--ghost" type="button" aria-expanded={visible} onClick={()=>setVisible(!visible)}>
        {visible?'Hide simulation':'Show simulation'}</button>
    </header>
    {visible && <div className="analysis-split">
      <ExampleMap areas={areas} active={active} onSelect={select} key={String(showLow)}/>
      <div className="analysis-panel">
        <div className="analysis-head">
          {showLow && <div className="analysis-switch" role="group" aria-label="Simulated areas">
            {areas.map((a,i)=><button type="button" key={a.zone} aria-pressed={i===active} onClick={()=>select(i)}>{a.zone}</button>)}
          </div>}
          <span className="scenario-badge">Simulated · Active</span>
        </div>
        <div aria-live="polite">
          <h3>{record.zone} · {record.confidence}% confidence</h3>
          <p>{record.reason}</p>
          <dl className="scenario-values">
            <div><dt>Messages</dt><dd>{total}</dd></div>
            <div><dt>Sender names</dt><dd>{record.variants}</dd></div>
            <div><dt>Channel</dt><dd>Public</dd></div>
          </dl>
          <details><summary>Message timeline · 30 min</summary>
            <ol>{record.volume.map((count,i)=><li key={i}><span>{5*i}–{5*i+5} min</span>
              <span><i style={{width:20*count+'%'}}/></span><b>{count}</b></li>)}</ol>
          </details>
          <p className="analysis-note">These fictional areas illustrate broad reception zones. No real report was filed.</p>
        </div>
      </div>
    </div>}
  </section>;
}
