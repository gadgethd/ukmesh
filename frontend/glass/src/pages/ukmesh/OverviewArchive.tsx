import { useState, type ReactNode } from 'react';
import { Link, useSearchParams } from 'react-router';
import { type OverviewResult } from '../../hooks/useStatsPageData.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { archivedTraffic, cutoff, hourLabel, shortStamp, utcClock } from '../statsWindow.js';
import { coastline } from './coastline.js';
import { inUnitedKingdom, locatorViewBox, project } from './locator.js';
import density from './density.json';
import { isPublicRepeater } from './publicRepeater.js';
import { loadCompleteNodeSnapshot } from './publicSnapshot.js';

const format = (value: number) => value.toLocaleString('en-GB');

// Keep each archive independent, including when the visitor returns via Back.
export function useArchiveChoice(section: 'sites' | 'traffic' | 'activity') {
  const [params, setParams] = useSearchParams();
  const archived = params.get(section) === 'archive';
  function chooseArchive(show: boolean) {
    const next = new URLSearchParams(params);
    if (show) next.set(section, 'archive');
    else next.delete(section);
    setParams(next, { replace: true, preventScrollReset: true });
  }
  return { archived, chooseArchive };
}

function Locations({ network, generation }: { network: string; generation: number }) {
  const [snapshot, setSnapshot] = useState<{ cells: number[][]; checkedAt: number }>();
  const [failed, setFailed] = useState(false);
  const { archived, chooseArchive } = useArchiveChoice('sites');
  const reload = useVisibilityPoll(async signal => {
    const nodes = await loadCompleteNodeSnapshot(signal, network, undefined, true);
    const grouped = new Map<string, number[]>();
    for (const { role, name, lat, lon } of nodes) {
      if (!isPublicRepeater({ role, name }) || lat == null || lon == null || !inUnitedKingdom(lat, lon)) continue;
      const y = Math.round(lat * 10), x = Math.round(lon / 0.15), k = y + ',' + x;
      const cell = grouped.get(k) ?? [y, x, 0];
      cell[2]++;
      grouped.set(k, cell);
    }
    if (!signal.aborted) {
      setSnapshot({ cells: [...grouped.values()], checkedAt: Date.now() });
      setFailed(false);
    }
  }, {
    scopeKey: network + generation, enabled: generation > 0, intervalMs: 600_000,
    timeoutMs: 20_000, onError: () => setFailed(true),
  });
  const grid = archived ? density : snapshot?.cells;
  const count = grid?.reduce((v, c) => v + c[2], 0);
  const unavailable = !archived && (failed || generation < 1);
  return <section className="oh-panel oh-geo" aria-labelledby="public-repeaters">
    <div className="oh-head">
      <div>
        <h2 id="public-repeaters">Public repeaters</h2>
        <p>{archived ? 'DEV archive · 13 Dec 2026' : snapshot ? 'Checked ' + shortStamp(snapshot.checkedAt)
          : unavailable ? 'Map unavailable' : 'Loading public sites…'}</p>
      </div>
      <strong>{count == null ? '—' : format(count)}</strong>
    </div>
    <div className="oh-locator">
      <svg viewBox={locatorViewBox.join(' ')} role="img"
        aria-label={count == null ? 'United Kingdom' : count + ' UK repeaters grouped by approximate area'}>
        <path d={coastline} fill="var(--land)" stroke="var(--edge)" strokeWidth="1.6" strokeLinejoin="round"/>
        {grid?.map(([y, x, n]) => {
          const [cx, cy] = project(y / 10, x * .15);
          return <circle key={y + ',' + x} cx={cx} cy={cy} r={2.3 + Math.sqrt(n) * 1.3}
            fill="currentColor" opacity={Math.min(.95, .52 + n * .09)}>
            <title>{n} {n === 1 ? 'repeater' : 'repeaters'}</title>
          </circle>;
        })}
      </svg>
      {unavailable ? <div className="oh-map-note" role="status">
        {snapshot && 'Map refresh failed.'}
        <button type="button" onClick={() => generation < 1 ? window.location.reload() : reload()}>Retry map</button>
      </div> : count === 0 && <div className="oh-map-note">No public positions recorded</div>}
    </div>
    <div className="oh-foot">
      <button type="button" onClick={() => chooseArchive(!archived)}>{archived ? 'Show current sites' : 'View site archive'}</button>
      <Link to="/regions">Regions →</Link>
    </div>
  </section>;
}

function Traffic({ result }: { result: OverviewResult }) {
  const { archived, chooseArchive } = useArchiveChoice('traffic');
  const [selectedHour, setSelectedHour] = useState<string>();
  const chart = result.data;
  const rows = archived ? archivedTraffic.rows : chart?.packetsPerHour ?? [];
  const end = archived ? archivedTraffic.end : chart && cutoff(chart);
  const total = archived ? archivedTraffic.total : chart?.summary.totalPackets24h;
  const peak = Math.max(1, ...rows.map(r => r.count));
  const focus = rows.find(row => row.hour === selectedHour);
  const series = rows.map((v, i) => [i * 24 + 12, 150 - v.count / peak * 130].join(',')).join(' ');
  const source = archived ? 'archive' : 'network';
  const params = new URLSearchParams({ source });
  if (end != null) params.set('asOf', new Date(end).toISOString());
  return <section className="oh-panel oh-traffic" aria-labelledby="home-traffic">
    <div className="oh-head">
      <h2 id="home-traffic">Packet receptions</h2>
      <select aria-label="Traffic window" value={archived ? 'archive' : 'current'}
        onChange={event => { chooseArchive(event.target.value === 'archive'); setSelectedHour(undefined); }}>
        <option value="current">Last 24h</option>
        <option value="archive">Archive · 6–7 Dec</option>
      </select>
    </div>
    <div className="oh-total">
      <b>{total == null ? '—' : format(total)}</b>
      <span>{total != null ? 'receptions in 24h' : result.failed ? 'Traffic unavailable' : 'Loading traffic…'}</span>
      {focus && end != null && <span className="oh-hour">
        {format(focus.count)} receptions · {hourLabel(focus.hour, end)}
      </span>}
    </div>
    <div className="oh-trace" onMouseLeave={() => setSelectedHour(undefined)} onBlur={() => setSelectedHour(undefined)}>
      {!!rows.length && <svg viewBox={'0 0 ' + rows.length * 24 + ' 150'} preserveAspectRatio="none" aria-hidden="true">
        <defs><linearGradient id="oh-fill" x2="0" y2="1"><stop stopColor="currentColor" stopOpacity=".22"/><stop offset="1" stopColor="currentColor" stopOpacity=".01"/></linearGradient></defs>
        <polygon points={'12,150 ' + series + ' ' + (rows.length * 24 - 12) + ',150'} fill="url(#oh-fill)"/>
        <polyline points={series} fill="none" stroke="currentColor" strokeWidth="2.2" vectorEffect="non-scaling-stroke"/>
      </svg>}
      {end != null && rows.map(({ hour, count }, i) => <button key={hour} type="button"
        aria-label={hourLabel(hour, end) + ', ' + format(count) + ' receptions'}
        onFocus={() => setSelectedHour(hour)} onPointerEnter={() => setSelectedHour(hour)}
        onClick={() => setSelectedHour(hour)} data-active={selectedHour === hour}>
        <i style={{ height: (count / peak * 86.6667) + '%' }}/>
        <span>{i % 6 === 0 ? utcClock(Math.max(Date.parse(hour), end - 86_400_000)) : ''}</span>
      </button>)}
    </div>
    <div className="oh-foot">
      <span>{archived ? archivedTraffic.label : end != null ? (result.failed ? 'Last update · ' : 'As of ') + shortStamp(end) : ''}</span>
      <Link to={'/stats?' + params}>Statistics →</Link>
    </div>
  </section>;
}

type OverviewProps = {
  children: ReactNode;
  network: string;
  generation: number;
  traffic: OverviewResult;
};

export function OverviewArchive({ children, network, generation, traffic }: OverviewProps) {
  return <div className="oh-archive">
    <Locations key={network + generation} network={network} generation={generation}/>
    <Traffic result={traffic}/>
    {children}
    <section className="oh-panel oh-start">
      <h2>Radio setup</h2>
      {([['/install','settings','Set up a companion'],['/flash','flash','Become an observer'],['/health-check','health','Test your connection'],['/docs','book','Radio guides']] as const).map(([to, name, label]) =>
        <Link key={to} to={to}><NavigationIcon name={name}/>{label}</Link>)}
    </section>
  </div>;
}
