import { useId, useState, type PointerEvent, type ReactNode } from 'react';
import { useSearchParams } from 'react-router';
import { archivedTraffic, dailyHistory, dayLabel, hourLabel, utcClock, utcDay } from './statsWindow.js';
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

export function ArchivedTrafficHistory() {
  return <HistoryPlot
    title={archivedTraffic.total.toLocaleString('en-GB') + ' receptions in 24h'}
    series={archivedTraffic.rows.map(row => ({ stamp: row.hour, count: row.count }))}
    end={archivedTraffic.end}
  />;
}

export function TrafficHistory({data, windowEnd}:{data:Statistics; windowEnd?:number}) {
  const [daily, setDaily] = useState(false);
  const [radio, setRadio] = useState(false);
  const end = windowEnd ?? Date.parse(data.packetsPerHour[data.packetsPerHour.length - 1]?.hour) + 3_600_000;
  const series = daily
    ? dailyHistory(data, end, radio)
    : (radio?data.radiosPerHour:data.packetsPerHour).map(r=>({stamp:r.hour,count:r.count}));
  return <HistoryPlot title="Traffic history" series={series} daily={daily} radio={radio} end={end}>
    <div className="analysis-controls">
      <select aria-label="Traffic metric" value={radio?'radio':'packet'} onChange={e=>setRadio(e.target.value==='radio')}>
        <option value="packet">Receptions</option><option value="radio">Radios</option>
      </select>
      <select aria-label="Reporting window" value={daily?'day':'hour'} onChange={e=>setDaily(e.target.value==='day')}>
        <option value="hour">24 hours</option><option value="day">7 days</option>
      </select>
    </div>
  </HistoryPlot>;
}

type HistoryProps = {
  title: string;
  series: { stamp: string; count: number }[];
  daily?: boolean;
  radio?: boolean;
  end: number;
  children?: ReactNode;
};

function HistoryPlot({title, series, daily, radio, end, children}: HistoryProps) {
  const readingId = useId();
  const [params] = useSearchParams();
  const [cursor, setCursor] = useState<string>();
  const linkedHour = daily ? undefined : params.get('hour');
  const peak = Math.max(0,...series.map(r=>r.count));
  const selected = series.findIndex(point => point.stamp === (cursor ?? linkedHour));
  const index = selected >= 0 ? selected : series.findIndex(point => point.count === peak);
  const point = series[index];
  const readout = point && (daily ? dayLabel(point.stamp, end) : hourLabel(point.stamp, end));
  function choose(index: number) {
    setCursor(series[Math.max(0, Math.min(series.length - 1, index))].stamp);
  }
  function selectBar(event: PointerEvent<HTMLDivElement>) {
    const { left, width } = event.currentTarget.getBoundingClientRect();
    choose(Math.floor((event.clientX - left) / width * series.length));
  }
  const label = radio?'radios':'receptions';
  return <section className="analysis-panel analysis-history">
    <div className="analysis-head"><h3>{title}</h3>{children}</div>
    {peak>0?<div className="analysis-plot" role="slider" tabIndex={0} aria-label={'Inspect '+label}
      aria-describedby={readingId}
      aria-valuemin={1} aria-valuemax={series.length} aria-valuenow={index+1}
      aria-valuetext={readout+' · '+point.count.toLocaleString('en-GB')+' '+label}
      onPointerDown={selectBar} onPointerMove={selectBar}
      onPointerLeave={event=>{if(event.pointerType==='mouse') setCursor(undefined)}}
      onKeyDown={event=>{
        const steps: Record<string,number> = {
          ArrowRight:index+1, ArrowUp:index+1, ArrowLeft:index-1, ArrowDown:index-1,
          Home:0, End:series.length-1,
        };
        if (!Object.hasOwnProperty.call(steps,event.key)) return;
        event.preventDefault();
        choose(steps[event.key]);
      }}>
      {series.map(({stamp,count},i)=>{
        const instant = Date.parse(stamp);
        const time = daily ? utcDay(instant) : utcClock(Math.max(instant, end - 86_400_000));
        return <div key={stamp} data-active={index===i}>
          <span>{count}</span><i style={{height:72*count/peak+'%'}}/>
          <small>{daily || i%4===0 ? time : ' '}</small>
        </div>;
      })}
    </div>:<p role="status">{series.length ? 'No '+label+' recorded during these '+(daily?'seven days.':'24 hours.') : 'No '+(daily?'daily':'hourly')+' breakdown is available for this snapshot.'}</p>}
    {(peak>0 || selected >= 0) && <p id={readingId}>{peak > 0 && point.count===peak && 'Peak · '}{readout} · {point.count.toLocaleString('en-GB')} {label}</p>}
  </section>;
}
