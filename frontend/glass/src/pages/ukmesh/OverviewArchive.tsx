import { useState, type ReactNode } from 'react';
import { Link, useSearchParams } from 'react-router';
import { type OverviewResult } from '../../hooks/useStatsPageData.js';
import { useMediaQuery } from '../../hooks/useMediaQuery.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { archivedTraffic, cutoff, shortStamp } from '../statsWindow.js';
import { HourlyTraffic } from './HourlyTraffic.js';
import { NetworkConditions, RegionalActivity } from './HomeSummaries.js';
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
    // Another panel can replace the URL before React renders its new params.
    const next = new URLSearchParams(window.location.search);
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
    <div className="oh-coverage">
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
      </div>
      {unavailable ? <div className="oh-map-note" role="status">
        {snapshot && 'Map refresh failed.'}
        <button type="button" onClick={() => generation < 1 ? window.location.reload() : reload()}>Retry map</button>
      </div> : count === 0 && <div className="oh-map-note">No public positions recorded</div>}
    </div>
    <div className="oh-foot">
      <button type="button" onClick={() => chooseArchive(!archived)}>{archived ? 'Show current sites' : 'View site archive'}</button>
      <Link to="/repeater">Repeaters <span aria-hidden="true">→</span></Link>
    </div>
  </section>;
}

function Traffic({ result }: { result: OverviewResult }) {
  const { archived, chooseArchive } = useArchiveChoice('traffic');
  const chart = result.data;
  const series = archived ? archivedTraffic : chart ? {
    rows: chart.packetsPerHour, total: chart.summary.totalPackets24h, end: cutoff(chart),
  } : undefined;
  return <section className="oh-panel oh-traffic" aria-labelledby="home-traffic">
    <div className="oh-head">
      <h2 id="home-traffic">Packet receptions</h2>
      <select aria-label="Traffic window" value={archived ? 'archive' : 'current'}
        onChange={event => chooseArchive(event.target.value === 'archive')}>
        <option value="current">Last 24h</option>
        <option value="archive">Archive · 6–7 Dec</option>
      </select>
    </div>
    <HourlyTraffic key={archived ? 'archive' : 'current'} series={series} archived={archived} failed={result.failed}/>
  </section>;
}

type OverviewProps = {
  children: ReactNode;
  network: string;
  generation: number;
  traffic: OverviewResult;
};

export function OverviewArchive({ children, network, generation, traffic }: OverviewProps) {
  // Keep sequential focus and reading order aligned with the two grid layouts.
  const compact = useMediaQuery('(max-width: 859px)');
  const map = <Locations key={'map-' + network + generation} network={network} generation={generation}/>;
  const chart = <Traffic key="traffic" result={traffic}/>;
  return <div className="oh-archive">
    {compact ? [chart, map] : [map, chart]}
    <RegionalActivity/>
    <NetworkConditions generation={generation}/>
    {children}
    <section className="oh-panel oh-tools" aria-labelledby="home-tools">
      <h2 id="home-tools">Radio setup</h2>
      {([['/install','settings','Set up a companion'],['/flash','flash','Become an observer'],['/health-check','health','Test your connection'],['/docs','book','Radio guides']] as const).map(([to, name, label]) =>
        <Link key={to} to={to}><NavigationIcon name={name}/>{label}<span aria-hidden="true">→</span></Link>)}
    </section>
  </div>;
}
