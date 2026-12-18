import { windMph } from '../../utils/ukUnits.js';
import {isPublicRepeater} from './publicRepeater.js';
import {useState,useLayoutEffect,useEffect,useRef} from 'react';
import { Link, useSearchParams } from 'react-router';
import {SitePageHeader} from '../shared/SitePageHeader.js';
import {NavigationIcon} from '../shared/SiteNavigation.js';
import {SiteConditionsReadings} from './Readings.js';
import {cachedConditions,loadSiteConditions,type SiteConditions} from './siteConditions.js';
import {byBookmark,byLastHeard,byName,matchRecords,type RecordSite,totalReceptions} from './publicDirectory.js';
import {useNodeLookup} from '../../hooks/useNodeNameSearch.js';
import {getCurrentSite} from '../../config/site.js';
import {useRuntimeFeatures} from '../../config/runtimeFeatures.js';
import './archive.css';

const clock=(i:number)=>new Date(Date.UTC(2026,11,13,15,30+i*5)).toISOString().slice(11,16);
const weatherTime=new Intl.DateTimeFormat('en-GB',{timeZone:'UTC',month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'});
function Conditions({site}:{site:RecordSite}){
  const [data,set]=useState<SiteConditions|null|undefined>(()=>cachedConditions(site.lat,site.lon));
  const [attempt,retry]=useState(0);
  useEffect(()=>{
    let request:AbortController|undefined;
    const read=async()=>{
      if(document.hidden||request)return;
      const current=new AbortController();
      request=current;
      try {
        const signal=AbortSignal.any([current.signal,AbortSignal.timeout(11_000)]);
        const result=await loadSiteConditions(site.lat,site.lon,{signal});
        if(!current.signal.aborted)set(result);
      } catch {
        if(!current.signal.aborted)set(null);
      } finally { request=undefined; }
    };
    // Wait for the selection to settle. Never display another site's measurements.
    const initial=setTimeout(read,260);
    const timer=setInterval(read,900000);
    document.addEventListener('visibilitychange',read);
    return ()=>{clearTimeout(initial);clearInterval(timer);request?.abort();document.removeEventListener('visibilitychange',read)};
  },[site,attempt]);
  return <section className="archive-weather" aria-busy={data===undefined}>
    <header className="archive-title">
      <div>
        <h2 title={site.name}>{site.name}</h2>
        <p>DEV archive · Last heard 13 Dec 2026 at {site.lastHeard} UTC</p>
      </div>
      <h3>Site conditions</h3>
    </header>
    <div className="weather-heading">
      {data===undefined && <span className="ui-visually-hidden" role="status">Loading conditions</span>}
      {data===null && <button className="weather-retry" onClick={()=>{set(undefined);retry(x=>x+1)}}>Retry weather</button>}
    </div>
    <div className="weather-instruments">
      <SiteConditionsReadings conditions={data??undefined}/>
    </div>
    <dl className="forecast-values">{[
      ['Rain & snow · 24h',data?.precipitationNext24hMm==null?'—':data.precipitationNext24hMm.toFixed(1)+' mm'],
      ['Peak gust · 24h',data?.maxGustNext24hKmh==null?'—':windMph(data.maxGustNext24hKmh)+' mph'],
      ['Cloud now',data?.cloudPct==null?'—':Math.round(data.cloudPct)+'%']
     ].map(([k,v])=><div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
    <p className="weather-source"><a href="https://open-meteo.com/" rel="noreferrer" target="_blank">Open-Meteo</a> · {data===null?'Weather unavailable':'Modelled conditions'}{data?.observedAt?' · '+weatherTime.format(new Date(data.observedAt))+' UTC':''}</p>
  </section>
}

function Activity({site}:{site:RecordSite}){
 const values=site.counts,peak=Math.max(1,...values);
 return <section className="archive-history">
  <div className="history-head">
   <h3>Advert receptions</h3>
   <p>13 Dec 2026 · 15:30–16:30 UTC</p>
   <strong>{totalReceptions(site)} total</strong>
  </div>
  <div className="archive-plot">{values.map((v,i)=><div key={i} title={clock(i)+' UTC · '+v+' receptions'}><span>{v}</span><i style={{height:'calc((100% - 3.35em) * '+(v/peak)+')'}}/><small>{i%3===0?clock(i):' '}</small></div>)}</div>
  <p>5-minute intervals · One advert can reach multiple receivers.</p>
 </section>
}

function Finder({selected}:{selected:number}){
 const [search,query]=useState('');
 const [alphabetical,sort]=useState(false);
 const input=useRef<HTMLInputElement>(null);
 const {privacyGeneration}=useRuntimeFeatures();
 const {nodes}=useNodeLookup(search.trim().length>=2?search:'',{network:getCurrentSite().networkFilter,privacyGeneration});
 const live=nodes.filter(isPublicRepeater);
 const matches=matchRecords(search,alphabetical?byName:byLastHeard);
 const list=useRef<HTMLDivElement>(null);
 // Measure the results slot, independent of the number of rendered rows.
 // Use a record index as the anchor so resizing keeps a bookmark in view.
 const [perPage,resizePage]=useState(12);
 const [anchor,move]=useState(()=>Math.max(0,byLastHeard.findIndex(item=>item.index===selected)));
 const start=Math.floor(anchor/perPage)*perPage;
 useLayoutEffect(()=>{
   const slot=list.current;
   if (!slot) return;
   const measure=()=>{
     const target=parseFloat(getComputedStyle(slot).getPropertyValue('--row-height'));
     resizePage(target ? Math.max(1, Math.floor(slot.clientHeight/target)) : 12);
   };
   const observer=new ResizeObserver(measure);
   observer.observe(slot);
   measure();
   return ()=>observer.disconnect();
 },[]);
 const page=matches.slice(start,start+perPage);
 const [expanded,expand]=useState(false);

 const jump=(to:number)=>{move(to);list.current?.scrollTo({top:0})};
 const change=(value:string)=>{query(value);jump(0);expand(true)};
 useEffect(()=>{
   const visit=()=>{
     const id=Number(new URLSearchParams(location.search).get('record')??byLastHeard[0].index);
     query('');sort(false);jump(Math.max(0,byLastHeard.findIndex(item=>item.index===id)));
   };
   window.addEventListener('popstate',visit);
   return ()=>window.removeEventListener('popstate',visit);
 },[]);
 return <section className="archive-list" data-expanded={expanded}>
   <div className="directory-heading">
     <label htmlFor="find-site">Find a repeater</label>
     <Link to="/repeater?directory=1">DEV network ↗</Link>
   </div>
   <div className="directory-tools">
    <div className="archive-query">
      <NavigationIcon name="search"/>
      <input ref={input} id="find-site" type="search" maxLength={160} autoComplete="off" aria-controls="archive-results"
        placeholder="Name or callsign" value={search} onFocus={()=>expand(true)} onChange={e=>change(e.target.value)}
        onKeyDown={e=>{
          if (e.nativeEvent.isComposing) return;
          if (e.key==='Enter') {
            e.preventDefault();
            const first=list.current?.querySelector('a');
            if(first){input.current?.blur();first.click()}
          }
          if (e.key==='ArrowDown'){e.preventDefault();expand(true);list.current?.querySelector('a')?.focus()}
          if(e.key==='Escape'){if(search)change('');else{input.current?.blur();expand(false)}}
        }}/>
    </div>
    <button type="button" className="archive-menu-toggle" aria-expanded={expanded} aria-controls="archive-results" onClick={()=>expand(!expanded)}>{expanded?'Close':'Browse'}</button>
   </div>
   <div className="directory-meta">
     <span aria-live="polite">{matches.length.toLocaleString('en-GB')} {matches.length===1?'repeater':'repeaters'} · 13 Dec</span>
     <select aria-label="Sort repeaters" value={alphabetical?'name':'time'} onChange={e=>{sort(e.target.value==='name');jump(0)}}>
       <option value="time">Last heard</option><option value="name">Name A–Z</option>
     </select>
   </div>
   <div className="directory-results" ref={list} id="archive-results" onKeyDown={e=>{
      if(!['ArrowDown','ArrowUp','Escape'].includes(e.key))return;
      e.preventDefault();
      const rows=Array.from(list.current?.querySelectorAll('a')??[]);
      const next=rows.indexOf(e.target as HTMLAnchorElement)+(e.key==='ArrowUp'?-1:1);
      if(e.key==='Escape'||next<0)input.current?.focus();else rows[next]?.focus()
   }}>
    {live.map(n=><Link key={n.node_id} to={'/repeater?'+new URLSearchParams({q:search,node:n.node_id})}><span>{n.name||'Repeater'}</span><small>DEV</small></Link>)}
    {page.map((s,offset)=><Link key={s.index} aria-current={selected===s.index?'true':undefined} to={'/repeater?record='+s.index}
       onClick={e=>{if(!e.ctrlKey&&!e.metaKey&&!e.shiftKey&&!e.altKey){move(start+offset);expand(false);if(s.index===selected)e.preventDefault()}}}>
       <span>{s.name}</span><time title="Last heard · UTC">{s.lastHeard}</time></Link>)}
    {!matches.length&&!live.length&&<div className="no-repeaters"><p>No matching repeaters.</p><button onClick={()=>{change('');input.current?.focus()}}>Clear search</button></div>}
   </div>
   <div className="archive-paging">
     <span>{matches.length?start+1:0}–{start+page.length} of {matches.length} · UTC</span>
     <button disabled={start===0} onClick={()=>jump(start-perPage)} aria-label="Previous repeaters">←</button>
     <button disabled={start+perPage>=matches.length} onClick={()=>jump(start+perPage)} aria-label="Next repeaters">→</button>
   </div>
 </section>
}

export function RecordBrowser(){
 const [params]=useSearchParams();
 const index=Number(params.get('record')??-1);
 const site=byBookmark.get(index)??byLastHeard[0];
 return <div className="record-browser">
  <SitePageHeader title="Repeaters" subtitle="UK Mesh · DEV"/>
  <div className="archive-body">
    <Finder selected={site.index}/>
    <div className="archive-detail">
      <Conditions site={site} key={site.index}/><Activity site={site}/>
    </div>
  </div>
 </div>
}
