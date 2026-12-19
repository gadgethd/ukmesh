import React, { useState } from 'react';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { useVisibilityPoll } from '../hooks/useVisibilityPoll.js';
import { fetchJson, statsEndpoint, uncachedEndpoint } from '../utils/api.js';
import { scopeKey } from '../utils/scope.js';
import { timeAgo } from '../utils/time.js';
import { useFlash } from '../hooks/useFlash.js';

type SiteStats = {
  packetsDay: number;
  nodesDay?: number;
  longestHop?: number;
  totalNodes: number;
  internationalNodes: number;
  internationalLastSeen: string | null;
  internationalLastCountry: string | null;
};

type LiveStatsSectionProps = {
  network?: string;
  observer?: string;
};

function readCount(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new Error('Invalid network count');
  }
  return value;
}

function optionalCount(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseSiteStats(value: unknown): SiteStats {
  if (!isRecord(value)) throw new Error('Stats response was not an object');
  return {
    packetsDay: readCount(value['packetsDay']),
    nodesDay: optionalCount(value['nodesDay']),
    longestHop: optionalCount(value['longestHop']),
    totalNodes: readCount(value['totalNodes']),
    internationalNodes: readCount(value['internationalNodes']),
    internationalLastSeen: typeof value['internationalLastSeen'] === 'string'
      ? value['internationalLastSeen']
      : null,
    internationalLastCountry: typeof value['internationalLastCountry'] === 'string'
      ? value['internationalLastCountry']
      : null,
  };
}

const countFormat = new Intl.NumberFormat('en-GB');
const hourlyFormat = new Intl.NumberFormat('en-GB', { maximumFractionDigits: 2 });

const StatValue: React.FC<{ value: number; unit?: string }> = ({ value, unit }) => {
  const flash = useFlash(value);
  return (
    <span className={`site-stat__value${flash ? ' tick-flash' : ''}`}>
      {countFormat.format(value)}{unit && <small> {unit}</small>}
    </span>
  );
};

const StatCard: React.FC<{ value: number | undefined; label: string; unit?: string; children?: React.ReactNode }> = ({
  value,
  label,
  unit,
  children,
}) => {
  return (
    <div className="site-stat" aria-hidden={value == null}>
      {value == null ? <span className="site-stat__value">—</span> : <StatValue value={value} unit={unit} />}
      <span className="site-stat__label">{label}</span>
      {children}
    </div>
  );
};

export const LiveStatsSection: React.FC<LiveStatsSectionProps> = ({ network, observer }) => {
  const { privacyGeneration } = useRuntimeFeatures();
  const key = scopeKey({ network, observer, privacyGeneration });
  const [snapshot, setSnapshot] = useState<{ key: string; stats?: SiteStats; failed: boolean }>();
  const current = snapshot?.key === key ? snapshot : undefined;
  const stats = current?.stats;
  const retry = useVisibilityPoll(async (signal) => {
    const payload = await fetchJson<unknown>(
      uncachedEndpoint(statsEndpoint({ network, observer })),
      { cache: 'no-store', signal },
      { timeoutMs: 15_000, maxBytes: 2 * 1024 * 1024 },
    );
    if (signal.aborted) return;
    setSnapshot({ key, stats: parseSiteStats(payload), failed: false });
  }, {
    scopeKey: key,
    enabled: privacyGeneration > 0,
    intervalMs: 5 * 60_000,
    timeoutMs: 15_000,
    onError: () => setSnapshot(prior => ({ key, stats: prior?.key === key ? prior.stats : undefined, failed: true })),
  });

  return (
    <section className="site-stats-section" aria-labelledby="home-network-stats">
      <div className="site-content">
        <div className="site-section__head">
          <h2 id="home-network-stats">Live network stats</h2>
          <p>
            {observer
              ? `Updates every 5 minutes from the selected observer feed.`
              : `Updates every 5 minutes from the shared packet feed.`}
          </p>
        </div>
        {(current?.failed || privacyGeneration < 1) && <div role="status">
          <p>{stats ? 'Showing the last network counts. The latest update failed.' : 'Network counts are unavailable.'}</p>
          <button type="button" className="site-btn site-btn--ghost"
            onClick={() => privacyGeneration < 1 ? window.location.reload() : retry()}>Retry network stats</button>
        </div>}
        {(stats || (!current?.failed && privacyGeneration > 0)) && <>
          <div className="mesh-home__packet-count">
            <StatCard value={stats?.packetsDay} label="Packet observations in 24 hours" />
            <p>{stats
              ? <>Average <strong>{hourlyFormat.format(stats.packetsDay / 24)}</strong> observations per hour</>
              : <span role="status">Loading network counts…</span>}</p>
          </div>
          <div className="site-stats-grid">
            {(!stats || stats.nodesDay != null) && <StatCard value={stats?.nodesDay} label="Radios heard sending in 24 hours" />}
            {(!stats || stats.longestHop != null) && <StatCard value={stats?.longestHop} unit="hops" label="Most hops in a 30-day window" />}
            <StatCard value={stats?.totalNodes} label="Nodes ever heard on the network" />
            <StatCard value={stats?.internationalNodes} label="International contacts">
              {stats?.internationalLastSeen && <span className="site-stat__hash">
                Last contact {timeAgo(stats.internationalLastSeen)}
                {stats.internationalLastCountry && ` (${stats.internationalLastCountry})`}
              </span>}
            </StatCard>
          </div>
        </>}
      </div>
    </section>
  );
};
