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
  const summary = summariseRepeaterSignal(links ?? [], history ?? [], node.node_id);
  const loading = links === undefined || history === undefined;
  const unavailable = links === null || history === null;
  const ready = !loading && !unavailable;
  const placeholder = loading ? '…' : '—';
  const meta = (value: string) => ready ? value : loading ? 'Waiting for evidence' : 'Evidence unavailable';
  const bestLinkName = summary.bestLink
    ? summary.bestLink.peerName || `${summary.bestLink.peerId.slice(0, 12)}…`
    : null;
  const tiles = [
    { label: 'Packets heard', value: ready ? formatCount(summary.packets) : placeholder, meta: meta('last 24h · up to 500 receptions') },
    { label: 'Median RX SNR', value: ready ? formatDb(summary.medianSnrDb, 'dB') : placeholder, meta: meta(`${summary.snrSamples} receptions with SNR`) },
    { label: 'Median RX RSSI', value: ready ? formatDb(summary.medianRssiDbm, 'dBm') : placeholder, meta: meta(`${summary.rssiSamples} receptions with RSSI`) },
    { label: 'Confirmed links', value: ready ? formatCount(summary.linkCount) : placeholder, meta: meta(`${summary.activeLinks} active in 72h`) },
    { label: 'Median link loss', value: ready ? formatDb(summary.medianLossDb, 'dB') : placeholder, meta: meta('ITM terrain estimate') },
    {
      label: 'Route depth',
      value: ready ? formatHops(summary.medianHops) : placeholder,
      meta: meta(summary.p90Hops === null
        ? 'No hop samples'
        : `90th pct ${formatHops(summary.p90Hops)} · max ${summary.maxHops ?? '—'}`),
    },
  ];

  return (
    <>
      <div className="repeater-details-card__section">
        <h3>At a glance</h3>
        <p className="repeater-details-card__desc">
          Recent receptions and confirmed links for this repeater. Signal figures describe what this repeater heard; they are not a coverage guarantee.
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
        {ready && summary.bestLink && bestLinkName && (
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
