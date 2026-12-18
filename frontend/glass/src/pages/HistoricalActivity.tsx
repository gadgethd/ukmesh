import { useState } from 'react';
import { CompanionRanking } from './CompanionRanking.js';
import distribution from './companion-archive.json';

// Only the frequency distribution of message counts leaves the retained database.
// Same packet visibility, public sender and distinct-hash rules as companion-activity.
const ranges = [[1,1],[2,5],[6,10],[11,20],[21,50],[51,Infinity]].map(([lo,hi]) => {
  const group=distribution.buckets.filter(r=>r.messages>=lo && r.messages<=hi);
  return {
    label:lo===hi?String(lo):hi===Infinity?lo+'+':lo+'–'+hi,
    senders:group.reduce((sum,r)=>sum+r.senders,0),
    messages:group.reduce((sum,r)=>sum+r.senders*r.messages,0),
  };
});
const messages = ranges.reduce((n,r)=>n+r.messages,0);
const senders = ranges.reduce((n,r)=>n+r.senders,0);

// No personal data or original sender names are stored. Expand each real
// frequency bucket into the corresponding number of anonymous chart rows.
const archivedSenders = distribution.buckets
  .flatMap(({senders,messages})=>Array<number>(senders).fill(messages))
  .sort((a,b)=>b-a)
  .map((count,i)=>({sender:'Radio '+String(i+1).padStart(3,'0'), message_count:count}));

export function CompanionArchive() {
  const [metric, select] = useState<'senders'|'messages'>('senders');
  const peak=Math.max(...ranges.map(row=>row[metric]));
  const total=metric==='senders'?senders:messages;
  return <section className="analysis-archive">
    <div className="analysis-head">
      <div><span className="analysis-kicker">UK Mesh archive · 6 Dec 06:00 – 7 Dec 06:00 UTC · 2026</span>
        <h2>Most chatty companions</h2></div>
      <div role="group" className="analysis-switch" aria-label="Count by">
        <button type="button" aria-pressed={metric==='senders'} onClick={()=>select('senders')}>Senders</button>
        <button type="button" aria-pressed={metric==='messages'} onClick={()=>select('messages')}>Messages</button>
      </div>
    </div>
    <div className="analysis-split">
      <CompanionRanking rows={archivedSenders} archived/>
      <div className="analysis-panel">
        <div className="analysis-metric"><strong>{total.toLocaleString('en-GB')}</strong> {metric}</div>
        <div className="analysis-plot" role="list" aria-label="Groups by messages per sender">
          {ranges.map(r=><div key={r.label} role="listitem" aria-label={r.label+' messages per sender, '+r[metric]+' '+metric}>
            <span>{r[metric]}</span><i style={{height:(72*r[metric]/peak)+'%'}}/><small>{r.label}</small>
          </div>)}
        </div>
        <p>Messages per sender in the recorded 24 hours. Duplicate receptions count once.</p>
      </div>
    </div>
  </section>;
}

// Retained public /api/spam/messages/incidents, 17 Dec 2026. Only dates,
// message totals and confidence scores, with all sender and location data omitted.
const incidents = [
  {start:'26 Nov',end:'13 Dec',messages:11,confidence:65},
  {start:'26 Nov',end:'13 Dec',messages:6,confidence:54},
  {start:'26 Nov',end:'11 Dec',messages:6,confidence:50},
  {start:'1 Dec',end:'10 Dec',messages:12,confidence:59},
];
const flagged = incidents.reduce((n,r)=>n+r.messages,0);

export function SpamArchive() {
  const [sort, setSort]=useState('recent');
  const ordered=incidents.slice();
  if(sort==='messages')ordered.sort((a,b)=>b.messages-a.messages);
  if(sort==='confidence')ordered.sort((a,b)=>b.confidence-a.confidence);
  return <section className="analysis-archive">
    <header className="analysis-head">
      <div><span className="analysis-kicker">UK Mesh archive · 26 Nov – 13 Dec 2026</span>
        <h2>Closed incidents</h2></div>
      <select aria-label="Sort archived incidents" value={sort} onChange={e=>setSort(e.target.value)}>
        <option value="recent">Last seen</option><option value="messages">Most messages</option>
        <option value="confidence">Highest confidence</option>
      </select>
    </header>
    <div className="analysis-split">
      <div className="analysis-panel">
        <div className="analysis-metric"><strong>{flagged}</strong> flagged messages across {incidents.length} incidents</div>
        <table className="analysis-table">
          <thead><tr><th scope="col">First seen</th><th scope="col">Last seen</th>
            <th scope="col">Messages</th><th scope="col">Confidence</th></tr></thead>
          <tbody>{ordered.map(row=><tr key={row.confidence}>
            <td>{row.start}</td><td>{row.end}</td><td>{row.messages}</td>
            <td><span className="analysis-score"><i aria-hidden="true" style={{width:row.confidence+'%'}}/>{row.confidence}%</span></td>
          </tr>)}</tbody>
        </table>
      </div>
      <div className="analysis-panel"><h3>What the reports show</h3>
        <p>Spam Watch groups repeated messages, shared links and changes in sender name. A higher confidence score means the traffic more closely matches those patterns.</p>
        <p className="analysis-note">The archive includes closed reports at or above 50% confidence. Sender names, message text and locations are omitted.</p>
      </div>
    </div>
  </section>;
}
