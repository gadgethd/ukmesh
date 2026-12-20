import type { ReactNode } from 'react';
import { fmtTs, type OwnerLiveResponse } from '../../features/owner/model.js';
import { OwnerReadingRegion } from './OwnerReadingRegion.js';
import { reportStatus } from './reportStatus.js';
import './owner-priority.css';

type Props = {
  name: string;
  report: string | null;
  pending?: boolean;
  preview?: boolean;
  alerts?: OwnerLiveResponse['alerts'];
  error?: string | null;
  accountWarning?: boolean;
  onRetry?: () => void;
  change?: ReactNode;
  other?: ReactNode;
};
const priority = { error: 0, warn: 1, info: 2 };

// Use the same selection handler as the full identity cards. Keep account
// keys, node IDs and the selection out of the URL and browser storage.
export function RepeaterPicker({ names, selected, onSelect }: {
  names: string[];
  selected: number;
  onSelect: (index: number) => void;
}) {
  if (names.length < 2) return null;
  return <label className="owner-picker">Switch repeater
    <select className="site-select" value={selected} onChange={event => onSelect(Number(event.currentTarget.value))}>
      {selected < 0 && <option value={-1} disabled>Choose a repeater</option>}
      {names.map((name, i) => <option key={i} value={i}>
        {names.indexOf(name) === names.lastIndexOf(name) ? name : name + ' · ' + (i + 1)}
      </option>)}
    </select>
  </label>;
}

export function OwnerPriority({ name, report, pending, preview, alerts, error, accountWarning, onRetry, change, other }: Props) {
  const status = reportStatus(report, Date.now());
  const overdue = !pending && !preview && status === 'overdue';
  const hasReport = !!report && (preview || status !== 'unknown');
  const messages = [...(alerts ?? [])].sort((a,b) => priority[a.level] - priority[b.level]);
  return <section className="owner-priority" aria-labelledby="owner-selected-name">
    <div>
      <div className="owner-report-state">
        <span>{preview ? 'Archive repeater' : 'Linked repeater'}</span>
        {overdue && <strong>Report overdue</strong>}
      </div>
      <h2 id="owner-selected-name">{name}</h2>
      <div className="owner-report-time">{pending ? 'Awaiting first report' : hasReport
        ? <>Last report <time dateTime={report}>{fmtTs(report)}</time></> : 'Report time unavailable'}</div>
      {change}
    </div>
    <div className="owner-exceptions">
      <h3>{preview ? 'Example alerts' : 'Alerts'}</h3>
      <OwnerReadingRegion className="owner-alerts" label="Alerts">
        {error && <div className="owner-alert owner-alert--warn">
          <span>Couldn’t refresh alerts. Previous readings may be out of date.</span>
          <button type="button" onClick={onRetry}>Retry alerts</button>
        </div>}
        {!messages.length && !error && <span>
          {pending ? 'Alerts start after the first report.' : !alerts ? 'Checking alerts…'
            : overdue || !hasReport ? 'Waiting for a recent report.'
            : accountWarning ? 'Check the MQTT warning below.' : preview ? 'No example alerts' : 'No current alerts'}
        </span>}
        {messages.map(({level, message}, index) =>
          <article key={index} className={'owner-alert owner-alert--' + level}>
            <strong>{level === 'warn' ? 'Warning' : level === 'info' ? 'Info' : 'Error'}</strong>
            <span>{message}</span>
          </article>)}
      </OwnerReadingRegion>
    </div>
    {other}
  </section>;
}
