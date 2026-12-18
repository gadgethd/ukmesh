import { useState, type PointerEvent } from 'react';
import { fmtAxisDay, fmtPeakHour } from './statsTimeFormat.js';
import type { Statistics } from './statisticsExample.js';

export function Readouts({ values }: { values: [string, number | string][] }) {
  return <dl className="analysis-readouts">{values.map(([key, value]) =>
    <div key={key}><dt>{key}</dt><dd>{value.toLocaleString('en-GB')}</dd></div>)}</dl>;
}

export function utcTime(value: string | number) {
  return new Date(value).toLocaleString('en-GB', {
    timeZone: 'UTC', day:'numeric', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit',
  }) + ' UTC';
}

export function TrafficHistory({data}:{data:Statistics}) {
  const [daily, setDaily] = useState(data.summary.totalPackets24h === 0 && data.summary.totalPackets7d > 0);
  const [radio, setRadio] = useState(false);
  const series = daily
    ? (radio?data.radiosPerDay:data.packetsPerDay).map(r=>({stamp:r.day,count:r.count}))
    : (radio?data.radiosPerHour:data.packetsPerHour).map(r=>({stamp:r.hour,count:r.count}));
  const [cursor, setCursor] = useState<number | null>(null);
  const peak = Math.max(0,...series.map(r=>r.count));
  const index = cursor !== null && series[cursor] ? cursor : series.findIndex(point => point.count === peak);
  const point = series[index];
  const readout = point && (daily ? fmtAxisDay(point.stamp) : fmtPeakHour(point.stamp));
  function selectBar(event: PointerEvent<HTMLDivElement>) {
    const { left, width } = event.currentTarget.getBoundingClientRect();
    const at = Math.floor((event.clientX - left) / width * series.length);
    setCursor(Math.max(0, Math.min(series.length - 1, at)));
  }
  const label = radio?'radios':'packets';
  return <section className="analysis-panel analysis-history">
    <div className="analysis-head"><h3>Traffic history</h3>
      <div className="analysis-controls">
        <select aria-label="Traffic metric" value={radio?'radio':'packet'} onChange={e=>{setRadio(e.target.value==='radio');setCursor(null)}}>
          <option value="packet">Packets</option><option value="radio">Radios</option>
        </select>
        <select aria-label="Reporting window" value={daily?'day':'hour'} onChange={e=>{setDaily(e.target.value==='day');setCursor(null)}}>
          <option value="hour">24 hours</option><option value="day">7 days</option>
        </select>
      </div>
    </div>
    {peak>0?<div className="analysis-plot" role="slider" tabIndex={0} aria-label={'Inspect '+label}
      aria-valuemin={1} aria-valuemax={series.length} aria-valuenow={index+1}
      aria-valuetext={readout+' · '+point.count.toLocaleString('en-GB')+' '+label}
      onPointerDown={selectBar} onPointerMove={selectBar}
      onPointerLeave={event=>{if(event.pointerType==='mouse') setCursor(null)}}
      onKeyDown={event=>{
        const steps: Record<string,number> = {
          ArrowRight:index+1, ArrowUp:index+1, ArrowLeft:index-1, ArrowDown:index-1,
          Home:0, End:series.length-1,
        };
        if (!Object.hasOwnProperty.call(steps,event.key)) return;
        event.preventDefault();
        setCursor(Math.max(0,Math.min(series.length-1,steps[event.key])));
      }}>
      {series.map(({stamp,count},i)=>{
        const time=daily ? fmtAxisDay(stamp) :
          new Date(stamp).toLocaleTimeString('en-GB',{hour:'2-digit', minute:'2-digit'});
        return <div key={stamp} data-active={index===i}>
          <span>{count}</span><i style={{height:72*count/peak+'%'}}/>
          <small>{daily?time.replace(/^\S+ /,''):i%4===0?time:' '}</small>
        </div>;
      })}
    </div>:<p role="status">{series.length ? 'No '+label+' recorded during these '+(daily?'seven days.':'24 hours.') : 'No '+(daily?'daily':'hourly')+' breakdown is available for this snapshot.'}</p>}
    {peak>0 && <p>{point.count===peak && 'Peak · '}{readout} · {point.count.toLocaleString('en-GB')} {label}</p>}
  </section>;
}
