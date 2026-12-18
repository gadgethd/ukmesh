import { useSearchParams } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { Tab, TabList, TabPanel, Tabs } from '../components/ui/Tabs.js';
import { channelLabel } from '../components/stats/StatsPrimitives.js';
import type { StatsPageData } from '../hooks/useStatsPageData.js';
import { Readouts, TrafficHistory, utcTime } from './AnalyticsPanel.js';
import { exampleStatistics } from './statisticsExample.js';
import { StatisticsArchive } from './StatisticsArchive.js';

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

export function StatsContent({ snapshot }: { snapshot?: StatsPageData }) {
  const data = snapshot ? snapshot.data : exampleStatistics;
  const { loading, refreshing, loadError, lastUpdatedAt, reload } = snapshot ?? {};
  const [params, setParams] = useSearchParams();
  const active = sections.find(([key])=>key===params.get('tab'))?.[0] ?? 'overview';
  if (loading) return <LoadingIndicator label="Loading network statistics…" variant="block"/>;
  if (!data) return <section className="analysis-panel" role="alert">
    <h2>Statistics unavailable</h2>
    <p>{loadError ?? 'The network did not return a snapshot.'}</p>
    <button type="button" className="site-btn site-btn--ghost" onClick={reload}>Retry</button>
  </section>;
  const { summary, pathHashes:paths, signalSummary:signal } = data;
  const formatSignal=(n:number|null,unit:string)=>n==null?'—':n.toFixed(1)+' '+unit;
  return <>
    {snapshot && <div className="analysis-head">
      <div>
        <p role={loadError?'alert':'status'}>{loadError ? loadError+'. ' : ''}
          {lastUpdatedAt ? 'Snapshot from '+utcTime(lastUpdatedAt) : 'Snapshot time unavailable'}
        </p>
      </div>
      <button type="button" className="site-btn site-btn--ghost" disabled={refreshing} onClick={reload}>
        {refreshing?'Refreshing…':'Refresh'}
      </button>
    </div>}
    <div className="analysis-body">
      <Readouts values={[
        ['Packets · 24h',summary.totalPackets24h],['Packets · 7 days',summary.totalPackets7d],
        ['Radios heard · 24h',summary.uniqueRadios24h],['Peak hour · packets',summary.peakHourCount],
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
            {summary.totalPackets7d ? <TrafficHistory data={data}/> :
              <p className="analysis-empty">No packets recorded on this network in the last seven days.</p>}
            {!summary.totalPackets24h && <StatisticsArchive/>}
          </>}
          {active==='traffic' && <>
            <p className="analysis-note">Packet totals in the 24 hours before this snapshot.</p>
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
            <Breakdown title="Multibyte packets · 24h" rows={[
              ['Total',paths.multibytePackets24h],['Fully decoded',paths.fullyDecodedMultibyte24h],
            ]}/>
            <Breakdown title="Packet hops · 7 days" rows={data.hopDistribution.filter(row=>row.count>0).map(row=>[row.hops+(row.hops===1?' hop':' hops'),row.count])}/>
            <Breakdown title="Fully decoded · 7 days" rows={data.pathDecodeTrend.map(row=>[new Date(row.day).toLocaleDateString('en-GB',{day:'numeric',month:'short'}),row.fullyDecoded])}/>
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
