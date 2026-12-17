import { useState } from 'react';
import { fmtAxisTime, fmtAxisDay } from './statsTimeFormat.js';
import type { ChartData } from '../components/stats/StatsPrimitives.js';

export function Readouts({ values }: { values: [string, number | string][] }) {
  return <dl className="analysis-readouts">{values.map(([key, value]) =>
    <div key={key}><dt>{key}</dt><dd>{value.toLocaleString('en-GB')}</dd></div>)}</dl>;
}

export function utcTime(value: string | number) {
  return new Date(value).toLocaleString('en-GB', {
    timeZone: 'UTC', day:'numeric', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit',
  }) + ' UTC';
}

export function TrafficHistory({data}:{data:ChartData}) {
  const [daily, setDaily] = useState(data.summary.totalPackets24h === 0 && data.summary.totalPackets7d > 0);
  const [radio, setRadio] = useState(false);
  const series = daily
    ? (radio?data.radiosPerDay:data.packetsPerDay).map(r=>({stamp:r.day,count:r.count}))
    : (radio?data.radiosPerHour:data.packetsPerHour).map(r=>({stamp:r.hour,count:r.count}));
  const peak = Math.max(0,...series.map(r=>r.count));
  const label = radio?'radios':'packets';
  return <section className="analysis-panel analysis-history">
    <div className="analysis-head"><h3>Traffic history</h3>
      <div className="analysis-controls">
        <select aria-label="Traffic metric" value={radio?'radio':'packet'} onChange={e=>setRadio(e.target.value==='radio')}>
          <option value="packet">Observed packets</option><option value="radio">Unique radios</option>
        </select>
        <select aria-label="Reporting window" value={daily?'day':'hour'} onChange={e=>setDaily(e.target.value==='day')}>
          <option value="hour">24 hours</option><option value="day">7 days</option>
        </select>
      </div>
    </div>
    {peak>0?<div className="analysis-plot" role="list">
      {series.map(({stamp,count},i)=>{
        const time=daily?fmtAxisDay(stamp):fmtAxisTime(stamp);
        return <div key={stamp} role="listitem" title={time+' · '+count+' '+label} aria-label={time+' · '+count+' '+label}>
          <span>{count}</span><i style={{height:72*count/peak+'%'}}/>
          <small>{daily?time.replace(/^\S+ /,''):i%4===0?time:' '}</small>
        </div>;
      })}
    </div>:<p role="status">{series.length ? 'No '+label+' recorded during these '+(daily?'seven days.':'24 hours.') : 'No '+(daily?'daily':'hourly')+' breakdown is available for this snapshot.'}</p>}
    {peak>0 && <p>Peak of {peak.toLocaleString('en-GB')} {label} per {daily?'day':'hour'} · Local time</p>}
  </section>;
}
