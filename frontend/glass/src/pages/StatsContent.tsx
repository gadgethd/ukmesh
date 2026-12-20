import { Link, useSearchParams } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { Tab, TabList, TabPanel, Tabs } from '../components/ui/Tabs.js';
import { channelLabel } from '../components/stats/StatsPrimitives.js';
import type { StatsPageData, useInventory } from '../hooks/useStatsPageData.js';
import { Readouts, TrafficHistory, utcTime } from './AnalyticsPanel.js';
import { exampleStatistics, type Statistics } from './statisticsExample.js';
import { archivedTraffic } from './statsWindow.js';
import { dailyArchiveTotal } from './StatisticsArchive.js';

const sections = [
  ['overview','Overview'],['traffic','Traffic'],['paths','Paths'],['signal','Signal'],
] as const;

function Breakdown({title, rows}: {title:string; rows:[string,number][]}) {
  const max=Math.max(1,...rows.map(([,n])=>n));
  return <section className="analysis-panel">
    <h3>{title}</h3>
    {rows.length ? <div className="analysis-breakdown">
      {rows.map(([label,n],i)=><div key={i}>
        <span>{label}</span>
        <span aria-hidden="true"><i style={{width:100*n/max+'%'}}/></span>
        <b>{n.toLocaleString('en-GB')}</b>
      </div>)}
    </div>:<p>No records for this period.</p>}
  </section>;
}

function mostFrequent(rows: { label: string; count: number }[]) {
  const highest = rows.reduce((peak, row) => Math.max(peak, row.count), 0);
  if (!highest) return '—';
  const leaders = rows.filter(row => row.count === highest);
  const name = leaders.length === 1 ? leaders[0].label : leaders.length + ' tied';
  return name + ' · ' + highest.toLocaleString('en-GB');
}

function SnapshotDetails({ data }: { data: Statistics }) {
  const { multibytePackets24h: paths, fullyDecodedMultibyte24h: decoded } = data.pathHashes;
  const { medianSnr, snrSamples24h } = data.signalSummary;
  return <dl className="stats-details" aria-label="Traffic and signal in the last 24 hours">
    <div><dt>Top packet type · 24h</dt><dd>{mostFrequent(data.packetTypes)}</dd></div>
    <div><dt>Top route type · 24h</dt><dd>{mostFrequent(data.routeTypes)}</dd></div>
    <div><dt>Multibyte fully decoded · 24h</dt>
      <dd>{paths ? decoded.toLocaleString('en-GB') + ' of ' + paths.toLocaleString('en-GB') : '—'}</dd>
    </div>
    <div><dt>Median SNR · 24h</dt><dd>{snrSamples24h > 0 && medianSnr != null ? medianSnr.toFixed(1) + ' dB' : '—'}</dd></div>
  </dl>;
}

function ArchiveChoices() {
  return <section className="analysis-panel stats-archives">
    <h3>UK Mesh archives</h3>
    <Link to="/stats?source=archive">
      <span>Hourly traffic <small>{archivedTraffic.label}</small></span>
      <span>{archivedTraffic.total.toLocaleString('en-GB')} receptions</span>
      <span aria-hidden="true">→</span>
    </Link>
    <Link to="/stats?source=daily">
      <span>Daily traffic and paths <small>10–13 Dec 2026 · Partial data</small></span>
      <span>{dailyArchiveTotal.toLocaleString('en-GB')} receptions</span>
      <span aria-hidden="true">→</span>
    </Link>
  </section>;
}

type InventoryResult = ReturnType<typeof useInventory>;
type ContentProps =
  | { example: true; snapshot?: never; inventory?: never }
  | { example?: false; snapshot: StatsPageData; inventory: InventoryResult };

function InternationalNodes({ inventory }: { inventory: InventoryResult }) {
  const { data, failed, asOf, loading, refreshing, reload } = inventory;
  const reported = data?.internationalStatus === 'reported';
  const below = data?.internationalStatus === 'below-threshold';
  return <section className="analysis-panel stats-international">
    <h3>International nodes heard · 1h</h3>
    <p role="status">
      <strong>{reported ? data.internationalNodes?.toLocaleString('en-GB')
        : below ? 'Below reporting threshold' : loading ? 'Checking…' : 'Count unavailable'}</strong>
      {asOf != null && ' · ' + utcTime(asOf)}
      {failed && data && ' · Refresh failed'}
    </p>
    {(failed || (!loading && !reported && !below)) &&
      <button type="button" className="site-btn site-btn--ghost" disabled={refreshing} onClick={reload}>Retry count</button>}
    <details>
      <summary>Which nodes count?</summary>
      <p>We count public nodes heard in the last hour with positions in the mapped areas of
        Belgium, Denmark, Finland, France, Germany, Italy, the Netherlands, Norway, Poland,
        the Republic of Ireland, Spain and Sweden. A reply from the node isn’t required.</p>
      <p>Coastal positions can fall up to 250 metres offshore. We exclude the UK and Crown dependencies
        and skip records with missing or zero latitude or longitude.</p>
      <p>To report a count, eligible nodes heard in the last seven days must have at least 20 recorded
        adverts between them across their full history.</p>
    </details>
  </section>;
}

export function StatsContent({ example, snapshot, inventory }: ContentProps) {
  const data = example ? exampleStatistics : snapshot.data;
  const { loading, refreshing, failed, windowEnd, reload } = snapshot ?? {};
  const [params, setParams] = useSearchParams();
  const active = sections.find(([key])=>key===params.get('tab'))?.[0] ?? 'overview';
  const fromHome = Date.parse(params.get('asOf') ?? '');
  const changed = windowEnd != null && Number.isFinite(fromHome) && windowEnd !== fromHome;
  if (loading) return <LoadingIndicator label="Loading network statistics…" variant="block"/>;
  if (!data) return <section className="analysis-panel" role="alert">
    <h2>Statistics unavailable</h2>
    <p>Couldn’t load the DEV network snapshot.</p>
    <button type="button" className="site-btn site-btn--ghost" onClick={reload}>Retry</button>
  </section>;
  const { summary, pathHashes:paths, signalSummary:signal } = data;
  const formatSignal=(n:number|null,unit:string)=>n==null?'—':n.toFixed(1)+' '+unit;
  return <>
    {snapshot && <div className="analysis-head stats-refresh">
      <div>
        <p role={failed ? 'alert' : 'status'}>
          {failed ? 'Refresh failed. ' : snapshot.stale && 'Stale snapshot · '}
          {windowEnd != null && <>DEV network · 24h to <time dateTime={new Date(windowEnd).toISOString()}>{utcTime(windowEnd)}</time>
            {changed && (windowEnd > fromHome ? ' · Newer snapshot than Home' : ' · Older snapshot than Home')}
          </>}
        </p>
      </div>
      <button type="button" className="site-btn site-btn--ghost" disabled={refreshing} onClick={reload}>
        {refreshing?'Refreshing…':'Refresh'}
      </button>
    </div>}
    <div className="analysis-body">
      <Readouts values={[
        ['Packet receptions · 24h',summary.totalPackets24h],['Receptions · 7 days',summary.totalPackets7d],
        ['Active radios · 24h',summary.uniqueRadios24h],['Peak hour · receptions',summary.peakHourCount],
      ]}/>
      <Tabs selectedKey={active} onSelectionChange={key=>{
        const next = new URLSearchParams(params);
        if(key==='overview')next.delete('tab');
        else next.set('tab', String(key));
        setParams(next,{replace:true});
      }} className="stats-page__tab-system">
        <TabList className="stats-page__tabs" aria-label="Stats sections">
          {sections.map(([id,label])=><Tab key={id} id={id} className={({isSelected})=>
            'stats-page__tab'+(isSelected?' stats-page__tab--active':'')}>{label}</Tab>)}
        </TabList>
        <TabPanel id={active} className="stats-page__tabpanel">
          {active==='overview' && <>
            {summary.totalPackets7d || params.has('hour') ? <TrafficHistory data={data} windowEnd={windowEnd}/> :
              <p className="analysis-empty">No receptions recorded on this network in the last seven days.</p>}
            {summary.totalPackets24h > 0 && <SnapshotDetails data={data}/>}
            {inventory && <InternationalNodes inventory={inventory}/>}
            {summary.totalPackets7d === 0 && !params.has('hour') && <ArchiveChoices/>}
          </>}
          {active==='traffic' && <>
            <p className="analysis-note">Receptions in the last 24 hours. A packet heard by two receivers counts twice.</p>
            <div className="analysis-matrix">
              <Breakdown title="Packet types" rows={data.packetTypes.map(row=>[row.label,row.count])}/>
              <Breakdown title="Route types" rows={data.routeTypes.map(row=>[row.label,row.count])}/>
              <Breakdown title="Channel messages" rows={data.channelTraffic.map(row=>[channelLabel(row.channel),row.count])}/>
              <Breakdown title="Transport codes" rows={data.transportCodes.map(row=>[row.label,row.count])}/>
            </div>
          </>}
          {active==='paths' && <div className="analysis-matrix">
            <Breakdown title="Hop widths · 24h" rows={[
              ['1 byte',paths.last24hHops.one_byte],['2 bytes',paths.last24hHops.two_byte],['3 bytes',paths.last24hHops.three_byte],
            ]}/>
            <Breakdown title="Multibyte receptions · 24h" rows={[
              ['Total',paths.multibytePackets24h],['Fully decoded',paths.fullyDecodedMultibyte24h],
            ]}/>
            <Breakdown title="Receptions by hops · 7 days" rows={data.hopDistribution.filter(row=>row.count>0).map(row=>[row.hops+(row.hops===1?' hop':' hops'),row.count])}/>
            <Breakdown title="Fully decoded · 7 days" rows={data.pathDecodeTrend.map(row=>[new Date(row.day).toLocaleDateString('en-GB',{day:'numeric',month:'short',timeZone:'UTC'}),row.fullyDecoded])}/>
          </div>}
          {active==='signal' && <div className="analysis-matrix">
            {([
              ['Received power', 'RSSI', signal.avgRssi, signal.medianRssi, signal.rssiSamples24h, 'dBm'],
              ['Signal-to-noise ratio', 'SNR', signal.avgSnr, signal.medianSnr, signal.snrSamples24h, 'dB'],
            ] as const).map(([name, label, mean, median, count, unit]) =>
              <section className="analysis-panel signal-metrics" key={label}>
                <h3>{name} · {label}</h3>
                {count > 0 ? <>
                  <dl>
                    <div><dt>Mean</dt><dd>{formatSignal(mean,unit)}</dd></div>
                    <div><dt>Median</dt><dd>{formatSignal(median,unit)}</dd></div>
                  </dl>
                  <p>{count.toLocaleString('en-GB')} readings · 24 hours</p>
                </> : <p>No {label} measurements in the last 24 hours.</p>}
              </section>)}
          </div>}
        </TabPanel>
      </Tabs>
    </div>
  </>;
}
