import type { MeshNode } from '../types/domain.js';
import type { NodeLink } from './ConfirmedNeighbours.js';
import { RepeaterWeather } from './RepeaterWeather.js';
import { summariseRepeaterSignal, type RepeaterHistoryRow } from '../features/repeater/summary.js';
import '../styles/repeater-overview.css';

function formatCount(value: number): string {
  return value.toLocaleString('en-GB');
}

function formatDb(value: number | null, unit: 'dB' | 'dBm'): string {
  return value === null ? '—' : `${value.toFixed(1)} ${unit}`;
}

function formatHops(value: number | null): string {
  return value === null ? '—' : `${value.toFixed(1)} hops`;
}

export function RepeaterOverview({ node, links, history }: {
  node: MeshNode;
  links: NodeLink[] | null | undefined;
  history: RepeaterHistoryRow[] | null | undefined;
}) {
  const summary = summariseRepeaterSignal(links ?? [], history ?? []);
  const loading = links === undefined || history === undefined;
  const bestLinkName = summary.bestLink
    ? summary.bestLink.peerName || `${summary.bestLink.peerId.slice(0, 12)}…`
    : null;
  const tiles = [
    { label: 'Packets heard', value: loading ? '…' : formatCount(summary.packets), meta: 'last 24h · up to 500 rows' },
    { label: 'Median SNR', value: loading ? '…' : formatDb(summary.medianSnrDb, 'dB'), meta: `${summary.snrSamples} observations with signal` },
    { label: 'Median RSSI', value: loading ? '…' : formatDb(summary.medianRssiDbm, 'dBm'), meta: `${summary.rssiSamples} observations with signal` },
    { label: 'Confirmed links', value: loading ? '…' : formatCount(summary.linkCount), meta: `${summary.activeLinks} active in 72h` },
    { label: 'Median link loss', value: loading ? '…' : formatDb(summary.medianLossDb, 'dB'), meta: 'ITM terrain estimate' },
    {
      label: 'Route depth',
      value: loading ? '…' : formatHops(summary.medianHops),
      meta: summary.p90Hops === null
        ? 'No hop samples'
        : `90th pct ${formatHops(summary.p90Hops)} · max ${summary.maxHops ?? '—'}`,
    },
  ];

  return (
    <>
      <div className="repeater-details-card__section">
        <h3>At a glance</h3>
        <p className="repeater-details-card__desc">
          Recent traffic and confirmed links for this repeater. Signal figures are what observers heard; they are not a coverage guarantee.
        </p>
        <div className="repeater-glance__grid" aria-busy={loading}>
          {tiles.map(tile => (
            <div className="repeater-glance__stat" key={tile.label}>
              <span className="repeater-details-card__label">{tile.label}</span>
              <span className="repeater-glance__value">{tile.value}</span>
              <span className="repeater-glance__meta">{tile.meta}</span>
            </div>
          ))}
        </div>
        {!loading && summary.bestLink && bestLinkName && (
          <p className="repeater-glance__best-link">
            Strongest confirmed link: <strong>{bestLinkName}</strong> — {Math.round(summary.bestLink.lossDb)} dB estimated ITM path loss.
          </p>
        )}
      </div>

      <div className="repeater-details-card__section">
        <h3>Conditions at this site</h3>
        <RepeaterWeather latitude={node.lat} longitude={node.lon} nodeId={node.node_id} />
      </div>
    </>
  );
}
