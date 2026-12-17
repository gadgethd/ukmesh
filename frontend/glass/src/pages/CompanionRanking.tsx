import { useMemo, useState } from 'react';
import { timeAgo } from '../utils/time.js';

type Companion = {
  sender:string;
  message_count:number;
  last_message_at?:string;
};

export function CompanionRanking({rows,archived=false,updated,liveCount=0}:{
  rows:Companion[];
  archived?:boolean;
  updated?:string;
  liveCount?:number;
}) {
  const [query, setQuery] = useState('');
  const [sort, setSort] = useState('count');
  const [limit, setLimit] = useState(10);
  const filtered = useMemo(()=>{
    const term = query.trim().toLowerCase();
    const list=rows.map((row,index)=>({...row,rank:index+1}))
      .filter(r=>r.sender.toLowerCase().includes(term));
    if (sort==='recent') list.sort((a,b)=>Date.parse(b.last_message_at??'')-Date.parse(a.last_message_at??''));
    if (sort==='name') list.sort((a,b)=>a.sender.localeCompare(b.sender));
    return list;
  },[rows,query,sort]);
  const top = Math.max(1,rows[0]?.message_count??1);
  return <section className="analysis-panel radio-ranking" aria-label={archived?'Archived companion rankings':'Most chatty companions'}>
    <div className="analysis-head">
      <h3>{archived?'Message rankings':'Most chatty companions'}</h3>
      <span className="analysis-kicker">{archived?'Anonymous archive':'Last 24 hours'}</span>
    </div>
    <div className="analysis-controls">
      <input type="search" aria-label={archived?'Find an anonymous radio':'Find a sender'}
        placeholder={archived?'Find a radio number':'Find a sender'} value={query}
        onChange={e=>{setQuery(e.target.value);setLimit(10)}}/>
      {!archived && <select aria-label="Sort senders" value={sort} onChange={e=>setSort(e.target.value)}>
        <option value="count">Most messages</option>
        <option value="recent">Last heard</option>
        <option value="name">Name A–Z</option>
      </select>}
    </div>
    {archived && <p>Radio numbers are anonymous labels assigned by rank. Counts come from the archive.</p>}
    {filtered.length>0 ? <>
      <ol className="radio-ranks" aria-label="Radios by message count" tabIndex={0}>
        {filtered.slice(0,limit).map(row=><li key={row.sender}>
          <span className="radio-rank">#{row.rank}</span>
          <div className="radio-rank-body">
            <div><b>{row.sender}</b>
              <strong>{row.message_count.toLocaleString('en-GB')} {row.message_count===1?'message':'messages'}</strong>
            </div>
            <div className="radio-rank-track" aria-hidden="true">
              <i style={{width:row.message_count/top*100+'%'}}/>
            </div>
          </div>
          {row.last_message_at && <time dateTime={row.last_message_at}>{timeAgo(row.last_message_at)}</time>}
        </li>)}
      </ol>
      <div className="radio-rank-foot">
        <span>{Math.min(limit,filtered.length)} of {filtered.length} senders</span>
        {filtered.length>10 && <button type="button" className="site-btn site-btn--ghost" onClick={()=>setLimit(limit===10?filtered.length:10)}>
          {limit===10?'Show all':'Show top 10'}
        </button>}
      </div>
    </> : <p role="status">No matching radios. <button className="site-btn" onClick={()=>setQuery('')}>Clear search</button></p>}
    {updated && <p className="analysis-note" role="status">Updated {updated} · Checks every minute{liveCount>0?' · '+liveCount+' new':''}</p>}
  </section>;
}
