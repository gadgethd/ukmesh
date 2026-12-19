import { useId, useRef, useState, type PointerEvent } from 'react';
import { Link } from 'react-router';
import { archivedTraffic, hourLabel, shortStamp, utcClock, utcInterval } from '../statsWindow.js';

type Row = { hour: string; count: number };
type Series = { rows: Row[]; end: number; total: number };
const format = new Intl.NumberFormat('en-GB').format;
const axis = new Intl.NumberFormat('en-GB', { notation:'compact', maximumFractionDigits:1 }).format;
const receptions = (n: number) => format(n) + (n === 1 ? ' reception' : ' receptions');

function HourlyTable({ rows, end, total, archived }: Series & { archived: boolean }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [open, setOpen] = useState(false);
  return <>
    <button type="button" aria-haspopup="dialog" onClick={() => {
      setOpen(true);
      dialog.current?.showModal();
    }}>Hourly table</button>
    <dialog className="oh-table" ref={dialog} aria-labelledby="hourly-title" onClose={() => setOpen(false)}>
      <div className="oh-head">
        <h2 id="hourly-title">Hourly receptions</h2>
        <button type="button" className="site-btn site-btn--ghost" onClick={() => dialog.current?.close()}>Close</button>
      </div>
      {open && <div className="oh-table-scroll" role="region" aria-label="Reception totals" tabIndex={0}>
        <table>
          <caption>{archived ? 'Archive' : 'DEV network'} · {utcInterval(end - 86_400_000, end)}</caption>
          <thead><tr><th scope="col">Interval</th><th scope="col">Receptions</th></tr></thead>
          <tbody>{rows.map(({hour, count}) =>
            <tr key={hour}><th scope="row">{hourLabel(hour, end)}</th><td>{format(count)}</td></tr>
          )}</tbody>
          <tfoot><tr><th scope="row">Total · 24h</th><td>{format(total)}</td></tr></tfoot>
        </table>
      </div>}
    </dialog>
  </>;
}

type TrafficProps = { series?: Series; archived: boolean; failed: boolean };

export function HourlyTraffic({ series, archived, failed }: TrafficProps) {
  const readingId = useId();
  const [selectedHour, setSelectedHour] = useState<string>();
  const [announcedEnd, setAnnouncedEnd] = useState<number>();
  const source = archived ? 'archive' : 'network';
  if (!series) return <>
    <div className="oh-total" role="status">
      <b>—</b><span>{failed ? 'Traffic unavailable' : 'Loading traffic…'}</span>
      <span className="oh-hour" aria-hidden="true"/>
    </div>
    <div className="oh-trace" aria-hidden="true"/>
    <div className="oh-foot">
      <span aria-hidden="true"/>
      <Link to="/stats?source=network">Statistics →</Link>
    </div>
  </>;

  const { rows, end, total } = series;
  const peak = Math.max(...rows.map(row => row.count));
  const tick = 10 ** Math.floor(Math.log10(Math.max(1, peak)));
  const maximum = Math.max(2, Math.ceil(peak / tick) * tick);
  const selected = rows.findIndex(row => row.hour === selectedHour);
  const index = selected >= 0 ? selected : peak ? rows.findIndex(row => row.count === peak) : rows.length - 1;
  const point = rows[index];
  const params = new URLSearchParams({ source, asOf: new Date(end).toISOString(), hour: point.hour });
  function describe(i: number) {
    return hourLabel(rows[i].hour, end) + ', ' + receptions(rows[i].count) + ', ' + (i + 1) + ' of ' + rows.length;
  }
  function choose(i: number, announce = false) {
    if (!rows[i]) return;
    setSelectedHour(rows[i].hour);
    setAnnouncedEnd(announce ? end : undefined);
  }
  function inspect(event: PointerEvent<HTMLDivElement>) {
    const { left, width } = event.currentTarget.getBoundingClientRect();
    const i = Math.floor((event.clientX - left) / width * rows.length);
    choose(Math.max(0, Math.min(rows.length - 1, i)));
  }
  return <>
    <div className="oh-total">
      <b>{format(total)}</b><span>{total === 1 ? 'reception' : 'receptions'} in 24h</span>
      <span className="oh-hour" id={readingId}>
        <strong>{receptions(point.count)}</strong>{' '}
        {hourLabel(point.hour, end)}
      </span>
    </div>
    <div className="oh-trace">
      <div className="oh-chart" aria-hidden="true">
        <div className="oh-vertical-axis">
          <span>{axis(maximum)}</span><span>{axis(maximum / 2)}</span><span>0</span>
        </div>
        <div className="oh-columns" onPointerDown={inspect}
          onPointerMove={event => { if (event.pointerType === 'mouse') inspect(event); }}>
          {rows.map((row, i) => <div key={row.hour} data-active={i === index} data-empty={!row.count}>
            <i style={{height:(100 * row.count / maximum) + '%'}}/>
          </div>)}
        </div>
        <div className="oh-time-axis">
          <span>{utcClock(end - 86_400_000)}</span>
          {[6,12,18].map(i => <span key={i} style={{left:(100 * i / rows.length) + '%'}}>
            {utcClock(Date.parse(rows[i].hour))}
          </span>)}
          <span>{utcClock(end)}</span>
        </div>
      </div>
      <div className="oh-time-controls">
        <button type="button" aria-label="Previous hour" aria-disabled={index === 0}
          onClick={() => choose(index - 1, true)}>←</button>
        <input type="range" min={1} max={rows.length} step={1} value={index + 1}
          aria-label="Inspect hourly receptions" aria-valuetext={describe(index)} aria-describedby={readingId}
          onChange={event => choose(event.currentTarget.valueAsNumber - 1)}/>
        <button type="button" aria-label="Next hour" aria-disabled={index === rows.length - 1}
          onClick={() => choose(index + 1, true)}>→</button>
        <span role="status" className="ui-visually-hidden">{announcedEnd === end && selected >= 0 ? describe(index) : ''}</span>
      </div>
    </div>
    <div className="oh-foot">
      <span>{archived ? archivedTraffic.label : (failed ? 'Last update · ' : 'As of ') + shortStamp(end)}</span>
      <HourlyTable {...series} archived={archived}/>
      <Link to={'/stats?' + params}>Statistics →</Link>
    </div>
  </>;
}
