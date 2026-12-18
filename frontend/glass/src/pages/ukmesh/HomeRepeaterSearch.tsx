import {isPublicRepeater} from './publicRepeater.js';
import {useState,useRef,useEffect,type MouseEvent} from 'react';
import {Link} from 'react-router';
import {useNodeLookup} from '../../hooks/useNodeNameSearch.js';
import type {PublicScope} from '../../utils/scope.js';
import {NavigationIcon} from '../shared/SiteNavigation.js';
import {useRepeaterReturn} from './useRepeaterReturn.js';

type Directory=typeof import('./publicDirectory.js');
export default function HomeRepeaterSearch({scope}:{scope:PublicScope}){
 const [directory,load]=useState<Directory|null>();
 const {restored,remember}=useRepeaterReturn('home',scope);
 const [query,update]=useState(restored?.query??'');
 const [open,show]=useState(Boolean(restored));
 const [waiting,submit]=useState(false);
 const input=useRef<HTMLInputElement>(null);
 const results=useRef<HTMLDivElement>(null);
 const {nodes,status}=useNodeLookup(open&&query.trim().length>=2?query:'',scope,0,'header');
 const choose=(event:MouseEvent)=>{remember({query},event)};
 useEffect(()=>{
   if(!restored)return;
   update(restored.query);
   show(true);
   input.current?.focus();
 },[restored]);
 useEffect(()=>{
   if(open&&directory===undefined)void import('./publicDirectory.js').then(load,()=>load(null));
 },[open,directory]);
 const archived=directory?.matchRecords(query).slice(0,5)??[];
 const live=nodes.filter(isPublicRepeater);
 // Enter on a cold first visit can arrive before the archive chunk.
 // Only open a matching result, never the generic browse link by accident.
 useEffect(()=>{
   if (!waiting || !open || document.activeElement!==input.current) return;
   const first=results.current?.querySelector<HTMLAnchorElement>('a[data-result]');
   if (first) {submit(false);first.click()}
   else if(directory!==undefined && status!=='loading') submit(false);
 },[waiting,open,directory,status,query,nodes]);
 return <div className="home-finder" onBlur={e=>{
   submit(false);
   if(!e.currentTarget.contains(e.relatedTarget))show(false);
 }} onKeyDown={e=>{
   if(e.nativeEvent.isComposing) return;
   if(e.key==='Escape'){e.preventDefault();input.current?.focus();submit(false);show(false);return}
   const items=Array.from(results.current?.querySelectorAll('a')??[]);
   if(e.key==='Enter'&&e.target===input.current){
     e.preventDefault();
     if(!open)show(true);
     if(query.trim())submit(true);
     else results.current?.querySelector<HTMLAnchorElement>('a:last-child')?.click();
     return;
   }
   if(e.key!=='ArrowDown'&&e.key!=='ArrowUp')return;
   e.preventDefault();
   if(!open){show(true);return}
   const next=items.indexOf(e.target as HTMLAnchorElement)+(e.key==='ArrowDown'?1:-1);
   if(next<0)input.current?.focus();else items[next]?.focus()
 }}>
   <NavigationIcon name="search"/>
   <input ref={input} type="search" aria-label="Find a repeater" maxLength={160} placeholder="Find a repeater"
      autoComplete="off" aria-controls={open?"home-repeaters":undefined} onFocus={()=>show(true)} onClick={()=>show(true)} value={query}
      onChange={e=>{submit(false);update(e.target.value);show(true)}}/>
   {open&&<div id="home-repeaters" className="home-matches" ref={results} role="region" aria-label="Repeater search results">
     {live.map(n=><Link data-result key={n.node_id} onClick={choose} to={'/repeater?'+new URLSearchParams({node:n.node_id})}>
       {n.name||'Repeater'}<span>DEV</span></Link>)}
     {archived.length>0&&<small>13 Dec archive · Last heard UTC</small>}
     {archived.map(item=><Link data-result key={item.index} onClick={choose} to={'/repeater?record='+item.index}>
       {item.name}<time>{item.lastHeard}</time></Link>)}
     {!live.length&&!archived.length&&<p role="status">{directory===undefined||status==='loading'?'Searching…'
       :directory===null?'Archive unavailable.':status==='error'?'No archive matches. DEV search unavailable.':'No matching repeaters.'}</p>}
     <Link to="/repeater" onClick={choose}>Browse repeaters <span>→</span></Link>
   </div>}
 </div>
}
