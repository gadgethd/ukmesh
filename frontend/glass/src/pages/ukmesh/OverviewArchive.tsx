import {isPublicRepeater} from './publicRepeater.js';
import archive from './network-hourly.json';
import {useState,type ReactNode} from 'react';
import {Link} from 'react-router';
import {coastline} from './coastline.js';
import density from './density.json';
import {NavigationIcon} from '../shared/SiteNavigation.js';
import {loadCompleteNodeSnapshot} from './publicSnapshot.js';
import {useVisibilityPoll} from '../../hooks/useVisibilityPoll.js';
import {getCurrentSite} from '../../config/site.js';
import {useRuntimeFeatures} from '../../config/runtimeFeatures.js';
import {fetchJson,withScopeParams} from '../../utils/api.js';

type Chart={
  snapshot:{generatedAt:string;scope:string;visibilityGeneration:number;scopeKind:string;status:string};
  packetsPerHour:{hour:string;count:number}[];
  summary:{totalPackets24h:number};
};
const time=(iso:string)=>iso.slice(11,16);
const format=(v:number)=>v.toLocaleString('en-GB');
function Locations({network,generation}:{network:string;generation:number}){
 const [cells,setCells]=useState<number[][]>();
 useVisibilityPoll(async signal=>{
   const nodes=await loadCompleteNodeSnapshot(signal,network,undefined,true);
   const grouped=new Map<string,number[]>();
   for(const {role,name,lat,lon} of nodes){
     if(!isPublicRepeater({role,name})||lat==null||lon==null||!(lat>=49&&lat<=61&&lon>=-11&&lon<=2.5))continue;
     const y=Math.round(lat*10),x=Math.round(lon/0.15),k=y+','+x;
     const cell=grouped.get(k)??[y,x,0];
     cell[2]++;
     grouped.set(k,cell);
   }
   if(!signal.aborted)setCells([...grouped.values()]);
 },{scopeKey:network+generation,enabled:generation>0,intervalMs:600_000,timeoutMs:20_000,onError:()=>setCells([])});
 const grid=cells?.length?cells:density;
 const count=grid.reduce((v,c)=>v+c[2],0);
 const north=Math.max(58.85,...grid.map(c=>c[0]/10+.2));
 const top=(56.3-north)*70;
 return <section className="oh-panel oh-geo">
   <div className="oh-head"><div><h2>Public repeaters</h2><p>{cells?.length?'DEV network':'DEV archive · 13 Dec 2026'}</p></div><strong>{format(count)}</strong></div>
   <div className="oh-locator">
    <svg viewBox={[-190,top,610,474-top].join(' ')} role="img" aria-label={count+' UK repeaters grouped by approximate area'}>
     <defs>
       <linearGradient id="land-light">
         <stop stopColor="white" stopOpacity="0"/>
         <stop offset=".16" stopColor="white"/>
         <stop offset=".89" stopColor="white"/>
         <stop offset="1" stopColor="white" stopOpacity="0"/>
       </linearGradient>
       <mask id="coast-edge" maskUnits="userSpaceOnUse" x="-190" y={top} width="610" height={474-top}>
         <rect x="-190" y={top} width="610" height={474-top} fill="url(#land-light)"/>
       </mask>
     </defs>
     <path mask="url(#coast-edge)" d={coastline} fill="var(--land)" stroke="var(--edge)" strokeWidth="1.2"/>
     {grid.map(([y,x,n])=><circle key={y+','+x} cx={(x*.15+6.9)*43} cy={(56.3-y/10)*70} r={2.3+Math.sqrt(n)*1.3} fill="currentColor" opacity={Math.min(.95,.52+n*.09)}><title>{n} {n===1?'repeater':'repeaters'}</title></circle>)}
    </svg>
   </div>
   <div className="oh-foot"><span>Grouped by area</span><Link to="/regions">Regions →</Link></div>
 </section>
}
function Traffic({network,generation}:{network:string;generation:number}){
 const [chart,setChart]=useState<Chart|null>();
 const [sample,setSample]=useState(-1);
 useVisibilityPoll(async signal=>{
   const data=await fetchJson<Chart>(withScopeParams('/api/stats/charts',{network}),{signal},{maxBytes:8*1024*1024,timeoutMs:12000});
   const {snapshot:s,packetsPerHour:rows}=data;
   if(s?.scope!==network||s.scopeKind!=='network'||s.status!=='complete'||s.visibilityGeneration!==generation||
      !Number.isFinite(Date.parse(s.generatedAt))||!Number.isSafeInteger(data.summary?.totalPackets24h)||
      !Array.isArray(rows)||!rows.length||rows.length>25||rows.some(r=>!Number.isSafeInteger(r.count)||r.count<0||!Number.isFinite(Date.parse(r.hour))))throw Error('Invalid hourly totals');
   if(!signal.aborted)setChart(data);
 },{scopeKey:network+generation,enabled:generation>0,intervalMs:300_000,timeoutMs:12000,onError:()=>setChart(null)});
 const [source,choose]=useState<string>();
 const historical=source==='archive'||(!source&&chart?.summary.totalPackets24h===0);
 const rows=historical?archive:chart?.packetsPerHour??[];
 const total=historical?archive.reduce((sum,r)=>sum+r.count,0):chart?.summary.totalPackets24h;
 const peak=Math.max(1,...rows.map(r=>r.count));
 const focus=rows[sample];
 const series=rows.map((v,i)=>[i*24+12,150-v.count/peak*130].join(',')).join(' ');
 return <section className="oh-panel oh-traffic">
    <div className="oh-head"><h2>Packet traffic</h2>
      <select aria-label="Traffic window" value={historical?'archive':'current'} onChange={e=>{choose(e.target.value);setSample(-1)}}>
       <option value="current">Last 24h{chart?' · '+format(chart.summary.totalPackets24h):''}</option>
       <option value="archive">Archive · 6–7 Dec</option>
      </select></div>
    <div className="oh-total"><b>{total==null?'—':format(focus?.count??total)}</b><span>{focus?time(focus.hour)+' UTC':historical?'receptions in 24h':chart?'packets in 24h':chart===null?'Traffic unavailable':'Loading traffic…'}</span></div>
    <div className="oh-trace" onMouseLeave={()=>setSample(-1)} onBlur={()=>setSample(-1)}>
     {!!rows.length&&<svg viewBox={'0 0 '+rows.length*24+' 150'} preserveAspectRatio="none" aria-hidden="true">
       <defs><linearGradient id="oh-fill" x2="0" y2="1"><stop stopColor="currentColor" stopOpacity=".22"/><stop offset="1" stopColor="currentColor" stopOpacity=".01"/></linearGradient></defs>
       <polygon points={'12,150 '+series+' '+(rows.length*24-12)+',150'} fill="url(#oh-fill)"/>
       <polyline points={series} fill="none" stroke="currentColor" strokeWidth="2.2" vectorEffect="non-scaling-stroke"/>
     </svg>}
     {rows.map(({hour,count},i)=><button key={hour} aria-label={time(hour)+' UTC, '+count+' packets'} onFocus={()=>setSample(i)} onPointerEnter={()=>setSample(i)} onClick={()=>setSample(i)} data-active={sample===i}>
       <i style={{height:(count/peak*86.6667)+'%'}}/><span>{i%6===0?time(hour):''}</span>
     </button>)}
    </div>
    <div className="oh-foot"><span>{historical?'6–7 Dec 2026 · 06:00–06:00 UTC':chart?'As of '+new Date(chart.snapshot.generatedAt).toLocaleString('en-GB',{timeZone:'UTC',day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'})+' UTC':''}</span><Link to="/stats">Statistics →</Link></div>
 </section>
}
export function OverviewArchive({children}:{children:ReactNode}){
 const network=getCurrentSite().networkFilter??'test';
 const {privacyGeneration:generation}=useRuntimeFeatures();
 return <div className="oh-archive">
   <Locations key={'map'+generation} network={network} generation={generation}/>
   <Traffic key={'traffic'+generation} network={network} generation={generation}/>
   {children}
   <section className="oh-panel oh-start">
    <h2>Radio setup</h2>
    {([['/install','settings','Set up a companion'],['/flash','flash','Become an observer'],['/health-check','health','Test your connection'],['/docs','book','Radio guides']] as const).map(([to,name,label])=>
      <Link key={to} to={to}><NavigationIcon name={name}/>{label}</Link>)}
   </section>
 </div>
}
