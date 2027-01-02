import { windMph } from '../../utils/ukUnits.js';
import {isPublicRepeater} from './publicRepeater.js';
import {useState,useLayoutEffect,useEffect,useRef,type RefObject} from 'react';
import { Link, useSearchParams } from 'react-router';
import {SitePageHeader} from '../shared/SitePageHeader.js';
import {NavigationIcon} from '../shared/SiteNavigation.js';
import {SiteConditionsReadings} from './Readings.js';
import {cachedConditions,loadSiteConditions,weatherSourceTime,type SiteConditions} from './siteConditions.js';
import {resolveRecord,byLastHeard,directoryOrder,matchRecords,type DirectoryOrder,type RecordSite,totalReceptions} from './publicDirectory.js';
import {useNodeLookup} from '../../hooks/useNodeNameSearch.js';
import {useRepeaterReturn} from './useRepeaterReturn.js';
import {useDirectoryRows} from '../shared/useDirectoryRows.js';
import {getCurrentSite} from '../../config/site.js';
import {useRuntimeFeatures} from '../../config/runtimeFeatures.js';
import './archive.css';

const clock=(i:number)=>new Date(Date.UTC(2026,11,13,15,30+i*5)).toISOString().slice(11,16);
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
        const result=await loadSiteConditions(site.lat,site.lon,{signal:current.signal});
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
  const missing=data?'N/A':'—';
  return <section className="archive-weather" aria-busy={data===undefined}>
    <header className="archive-title">
      <div>
        <h2 title={site.name}>{site.name}</h2>
        <p><strong>Archive</strong> · Last heard 13 Dec 2026 at {site.lastHeard} UTC</p>
      </div>
      <h3>Current weather and outlook</h3>
    </header>
    <div className="weather-heading">
      {data===undefined && <span className="ui-visually-hidden" role="status">Loading conditions</span>}
      {data===null && <button className="weather-retry" onClick={()=>{set(undefined);retry(x=>x+1)}}>Retry weather</button>}
    </div>
    <div className="weather-instruments">
      <SiteConditionsReadings conditions={data??undefined}/>
    </div>
    <dl className="forecast-values">{[
      ['Rain & snow · next 24h',data?.precipitationNext24hMm==null?missing:data.precipitationNext24hMm.toFixed(1)+' mm'],
      ['Peak gust · next 24h',data?.maxGustNext24hKmh==null?missing:windMph(data.maxGustNext24hKmh)+' mph'],
      ['Cloud now',data?.cloudPct==null?missing:Math.round(data.cloudPct)+'%']
     ].map(([k,v])=><div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
    <p className="weather-source"><a href="https://open-meteo.com/" rel="noreferrer" target="_blank">Open-Meteo</a> · {data===null?'Weather unavailable':'Modelled conditions'}{data?' · '+weatherSourceTime(data.observedAt):''}</p>
  </section>
}

function Activity({site}:{site:RecordSite}){
 const values=site.counts,peak=Math.max(0,...values);
 return <section className="archive-history">
  <div className="history-head">
   <h3>Advert receptions</h3>
   <p><strong>Archive</strong> · 13 Dec 2026 · 15:30–16:30 UTC</p>
   <strong>{totalReceptions(site)} total</strong>
  </div>
  <div className="archive-plot">{values.map((v,i)=><div key={i} title={clock(i)+' UTC · '+v+' receptions'}>
    <span className="ui-visually-hidden">{clock(i)} UTC · </span>
    <span>{v}</span><i data-peak={peak>0 && v===peak} style={{height:'calc((100% - 3.35em) * '+(peak?v/peak:0)+')'}}/>
    <small aria-hidden="true">{i%3===0?clock(i):' '}</small>
  </div>)}</div>
  <p className="archive-caption">
    <span>5-minute intervals · One advert can reach multiple receivers.</span>
    {peak>0 && <strong>Peak {peak} · {clock(values.indexOf(peak))} UTC</strong>}
  </p>
 </section>
}

function Finder({selected,search,query,input}:{
 selected:number|undefined;
 search:string;
 query:(value:string)=>void;
 input:RefObject<HTMLInputElement|null>;
}){
 const [order,sort]=useState<DirectoryOrder>('time');
 const {privacyGeneration}=useRuntimeFeatures();
 const site=getCurrentSite();
 const scope={network:site.networkFilter??site.network,observer:site.observerId,privacyGeneration};
 const {key,navigation,restored,remember}=useRepeaterReturn('archive',scope);
 const {nodes,status}=useNodeLookup(search.trim().length>=2?search:'',scope,0,'header');
 const live=nodes.filter(isPublicRepeater);
 const matches=matchRecords(search,directoryOrder[order]);
 const {list,perPage}=useDirectoryRows();
 // Use a record index as the anchor so resizing keeps a bookmark in view.
 const [anchor,move]=useState(()=>Math.max(0,byLastHeard.findIndex(item=>item.index===selected)));
 const start=Math.floor(anchor/perPage)*perPage;
 const page=matches.slice(start,start+perPage);
 const [expanded,expand]=useState(false);

 const jump=(to:number)=>{move(to);list.current?.scrollTo({top:0})};
 const change=(value:string)=>{query(value);jump(0);expand(true)};
 useLayoutEffect(()=>{
   if(navigation!=='POP')return;
   query(restored?.query??'');
   sort(restored?.order??'time');
   jump(restored?.anchor??Math.max(0,byLastHeard.findIndex(item=>item.index===selected)));
   expand(Boolean(restored));
 },[key,navigation,restored,query,selected]);
 useEffect(()=>{if(restored)input.current?.focus()},[restored,input]);
 const filter={query:search,order,anchor};
 return <section className="archive-list" data-expanded={expanded}>
   <div className="directory-heading">
     <label htmlFor="find-site">Find a repeater</label>
     <Link to="/repeater?directory=1" onClick={e=>remember(filter,e)}>DEV network ↗</Link>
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
     <select aria-label="Sort repeaters" value={order} onChange={e=>{sort(e.target.value as DirectoryOrder);jump(0)}}>
       <option value="time">Last heard</option><option value="name">Name A–Z</option><option value="receptions">Receptions</option>
     </select>
   </div>
   <div className="directory-columns" aria-hidden="true"><span>Repeater</span><span>Receptions</span><span>UTC</span></div>
   <div className="directory-results" ref={list} id="archive-results" onKeyDown={e=>{
      if(!['ArrowDown','ArrowUp','Escape'].includes(e.key))return;
      e.preventDefault();
      const rows=Array.from(list.current?.querySelectorAll('a')??[]);
      const next=rows.indexOf(e.target as HTMLAnchorElement)+(e.key==='ArrowUp'?-1:1);
      if(e.key==='Escape'||next<0)input.current?.focus();else rows[next]?.focus()
   }}>
    {live.map(n=><Link key={n.node_id} onClick={e=>remember(filter,e)} to={'/repeater?'+new URLSearchParams({node:n.node_id})}><span>{n.name||'Repeater'}</span><small>DEV</small></Link>)}
    {page.map((s,offset)=><Link key={s.index} aria-label={s.name+', '+s.total+' receptions, last heard '+s.lastHeard+' UTC'} aria-current={selected===s.index?'true':undefined} to={'/repeater?record='+s.index}
       onClick={e=>{
         if(s.index===selected&&!e.ctrlKey&&!e.metaKey&&!e.shiftKey&&!e.altKey){e.preventDefault();expand(false);return}
         if(remember({...filter,anchor:start+offset},e)){move(start+offset);expand(false)}
       }}>
       <span>{s.name}</span>
       <data value={s.total} title="Advert receptions · 15:30–16:30 UTC">{s.total.toLocaleString('en-GB')}</data>
       <time title="Last heard · UTC">{s.lastHeard}</time>
     </Link>)}
    {!matches.length&&!live.length&&<div className="no-repeaters">
      <p role="status">{status==='loading'?'Searching…':status==='error'?'No archive matches. DEV search unavailable.':'No matching repeaters.'}</p>
      <button onClick={()=>{change('');input.current?.focus()}}>Clear search</button>
    </div>}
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
 const [search,query]=useState('');
 const input=useRef<HTMLInputElement>(null);
 const requested=resolveRecord(params);
 // A search may hide the current site. Don't keep unrelated weather on screen
 // or automatically select a different repeater as the user types.
 const site=requested && matchRecords(search,[requested])[0];
 return <div className="record-browser">
  <SitePageHeader title="Repeaters" subtitle="UK Mesh · DEV"/>
  <div className="archive-body">
    <Finder selected={requested?.index} search={search} query={query} input={input}/>
    {site?<div className="archive-detail">
      <Conditions site={site} key={site.index}/><Activity site={site}/>
    </div>:<section className="archive-unavailable" aria-live="polite">
      <h2>{requested?'Select a repeater':'This repeater is unavailable'}</h2>
      <p>Search by name or callsign and choose a repeater to see its details.</p>
      <button type="button" className="site-btn site-btn--ghost" onClick={()=>input.current?.focus()}>Find a repeater</button>
    </section>}
  </div>
 </div>
}
