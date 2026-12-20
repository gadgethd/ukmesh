import { useState } from 'react';
import { Link } from 'react-router';
import { isStatusResp, type StatusResp } from '../../features/spam/payload.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { fetchJson } from '../../utils/api.js';
import { forecastSummary, startTimeline, validRun, type LandForecast } from '../forecastTimeline.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { shortStamp, utcClock } from '../statsWindow.js';
import { tierFor } from '../tropoModel.js';
import regions from './home-regions.json';
import { regionNames } from './regionNames.js';

const count = new Intl.NumberFormat('en-GB').format;

export function RegionalActivity() {
  return <section className="oh-panel oh-regions" aria-labelledby="home-regions">
    <div className="oh-head">
      <h2 id="home-regions">Regional activity</h2>
      <Link to="/regions">Regions <span aria-hidden="true">→</span></Link>
    </div>
    <div className="oh-region-source">
      <time dateTime="2026-11-10">Archive · 10 Nov 2026</time><span>Packets</span>
    </div>
    {regions.length ? <ol>
      {regions.map(({ name, packetsTotal }) => <li key={name}>
        <Link to={'/regions?' + new URLSearchParams({ region: name })}>
          <span>{regionNames[name] ?? name}</span>
          <span className="oh-region-meta">#{name}</span>
          <span className="oh-meter" aria-hidden="true"><i style={{width: 100 * packetsTotal / regions[0].packetsTotal + '%'}}/></span>
          <strong>{count(packetsTotal)}<span className="ui-visually-hidden"> packets</span></strong>
        </Link>
      </li>)}
    </ol> : <p>No named regions in this archive.</p>}
  </section>;
}

const minute = 60_000;
// A trip to the full page and Back shouldn't re-request these summaries.
// Keep one response per source in memory, scoped to the visibility generation.
function summarySource<T>(url: string, intervalMs: number, validate: (value: unknown) => value is T) {
  let last: { key: string; value: T; at: number } | undefined;
  return function useReading(key: string, enabled = true) {
    const [reading, setReading] = useState<{ key: string; value: T | null }>();
    useVisibilityPoll(async signal => {
      const age = last && Date.now() - last.at;
      if (!last || last.key !== key || age == null || age < 0 || age >= intervalMs / 2) {
        const value = await fetchJson(url, { signal, cache: 'no-store' },
          { maxBytes: 128 * 1024, timeoutMs: 10_000, validate });
        if (signal.aborted) return;
        last = { key, value, at: Date.now() };
      }
      setReading({ key, value: last.value });
    }, {
      scopeKey: key, enabled, intervalMs, timeoutMs: 10_000,
      onError: () => setReading({ key, value: null }),
    });
    return !enabled ? null : reading?.key === key ? reading.value : undefined;
  };
}

const useForecast = summarySource('/tropo/data/index.json', 5 * minute,
  (value): value is LandForecast => validRun(value as LandForecast));
const useIncidents = summarySource('/api/spam/messages/status?minConfidence=0.5', minute,
  (value): value is StatusResp => isStatusResp(value)
    && value.activeIncidents <= value.totalIncidents && value.ongoing === (value.activeIncidents > 0));

function TropoReading() {
  const data = useForecast('GBR-land');
  const now = Date.now();
  const outlook = data && forecastSummary(data, now);
  const step = data && !outlook?.expired ? startTimeline(data, now).step : undefined;
  return <Link to="/tropo">
    <NavigationIcon name="weather"/>
    <span>UK tropo forecast</span>
    <strong>{step ? tierFor(step.max_index).shortLabel : outlook?.expired ? 'Expired' : data === undefined ? 'Checking…' : 'Unavailable'}</strong>
    {step && <small>
      <time dateTime={step.valid}>{shortStamp(Date.parse(step.valid))}</time>
      {outlook?.stale && ' · Stale run'}
    </small>}
    {step && <small className="oh-peak">UK land peak {Math.round(step.max_index)}/150</small>}
    {outlook?.nextPeak && <small className="oh-context">
      Strongest window · {Math.round(outlook.nextPeak.max_index)}/150 · {shortStamp(Date.parse(outlook.nextPeak.valid))}
    </small>}
  </Link>;
}

function SpamReading({ generation }: { generation: number }) {
  const status = useIncidents(String(generation), generation > 0);
  return <Link to="/spam" data-ongoing={status?.ongoing}>
    <NavigationIcon name="shield"/>
    <span>Spam Watch</span>
    <strong>{status ? count(status.activeIncidents) + ' active' : status === undefined ? 'Checking…' : 'Unavailable'}</strong>
    {status && <small>Checked <time dateTime={status.updatedAt}>{utcClock(Date.parse(status.updatedAt))} UTC</time>
      <span className="oh-confidence"> · 50%+ confidence</span></small>}
    {status && <small className="oh-flagged">{count(status.messagesLast24h)} flagged in 24h</small>}
    {status && <small className="oh-context">
      {status.lastIncidentAt ? 'Last incident · ' + shortStamp(Date.parse(status.lastIncidentAt)) : 'No previous incidents recorded'}
    </small>}
  </Link>;
}

export function NetworkConditions({ generation }: { generation: number }) {
  return <section className="oh-panel oh-conditions" aria-labelledby="home-conditions">
    <h2 id="home-conditions">Network conditions</h2>
    <TropoReading/>
    <SpamReading generation={generation}/>
  </section>;
}
