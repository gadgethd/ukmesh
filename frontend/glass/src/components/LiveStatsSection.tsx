import { useFlash } from '../hooks/useFlash.js';
import { useInventory, type OverviewResult } from '../hooks/useStatsPageData.js';
import { shortStamp, utcClock, utcDay } from '../pages/statsWindow.js';
import type { PublicScope } from '../utils/scope.js';

const countFormat = new Intl.NumberFormat('en-GB');

function DailyCount({ value, label }: { value?: number; label: string }) {
  const flash = useFlash(value ?? 0);
  return <div className="oh-daily">
    <span>{label}</span>
    <b className={flash ? 'tick-flash' : undefined}>{value == null ? '—' : countFormat.format(value)}</b>
  </div>;
}

export function LiveStatsSection({ scope, traffic }: { scope: PublicScope; traffic: OverviewResult }) {
  const inventory = useInventory(scope);
  const { data: stats, asOf } = inventory;
  const end = traffic.windowEnd;
  return <section className="oh-stats" aria-label="Current DEV network">
    <div className="oh-readouts" aria-busy={traffic.loading || inventory.loading}>
      <div className="oh-scope">
        <em>DEV · 24h{traffic.stale && ' · Stale'}</em>
        {end != null ? <time dateTime={new Date(end).toISOString()} title={shortStamp(end)} aria-label={'24h to ' + shortStamp(end)}>
          {utcDay(end)} {utcClock(end)} UTC
        </time> : <span>{traffic.loading ? 'Loading 24h…' : '24h unavailable'}</span>}
      </div>
      <DailyCount label="Packet receptions" value={traffic.data?.summary.totalPackets24h}/>
      <DailyCount label="Active radios" value={traffic.data?.summary.uniqueRadios24h}/>
      <div className="oh-inventory">
        <span>Nodes recorded
          {asOf != null && <time dateTime={new Date(asOf).toISOString()} title={shortStamp(asOf)} aria-label={shortStamp(asOf)}>
            {utcClock(asOf)}<small> UTC</small>
          </time>}
          <strong>{stats ? countFormat.format(stats.totalNodes) : '—'}</strong>
        </span>
        <span>Longest path · 30d
          <strong>{stats?.longestHop == null ? '—' : countFormat.format(stats.longestHop) + (stats.longestHop === 1 ? ' hop' : ' hops')}</strong>
        </span>
      </div>
    </div>
    {inventory.failed && <div className="oh-status" role="status">
      {asOf ? 'Inventory refresh failed. Showing ' + shortStamp(asOf) + '.' : 'Inventory unavailable.'}
      <button type="button" onClick={inventory.reload} disabled={inventory.refreshing}>Retry inventory</button>
    </div>}
    {traffic.failed && <div className="oh-status" role="status">
      {end ? 'Traffic refresh failed. Showing ' + shortStamp(end) + '.' : 'Traffic unavailable.'}
      <button type="button" onClick={traffic.reload} disabled={traffic.refreshing}>Retry traffic</button>
    </div>}
  </section>;
}
