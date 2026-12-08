import React, { useState } from 'react';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { useVisibilityPoll } from '../hooks/useVisibilityPoll.js';
import { fetchJson, statsEndpoint, uncachedEndpoint } from '../utils/api.js';
import { scopeKey } from '../utils/scope.js';
import { timeAgo } from '../utils/time.js';
import { useFlash } from '../hooks/useFlash.js';
import { LoadingIndicator } from './LoadingIndicator.js';

type SiteStats = {
  packetsDay: number;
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseSiteStats(value: unknown): SiteStats {
  if (!isRecord(value)) throw new Error('Stats response was not an object');
  return {
    packetsDay: readCount(value['packetsDay']),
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

const StatCard: React.FC<{ value: number; label: string; children?: React.ReactNode }> = ({
  value,
  label,
  children,
}) => {
  const flash = useFlash(value);
  return (
    <div className="site-stat">
      <span className={`site-stat__value${flash ? ' tick-flash' : ''}`}>
        {value.toLocaleString()}
      </span>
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
    <section className="site-stats-section">
      <div className="site-content">
        <div className="site-section__head">
          <h2>Live network stats</h2>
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
        {stats ? <div className="site-stats-grid">
          <StatCard value={stats.packetsDay} label="Observed packets in the last 24 hours" />
          <StatCard value={stats.totalNodes} label="Nodes ever heard on the network" />
          <StatCard value={stats.internationalNodes} label="International contacts">
            {stats.internationalLastSeen && <span className="site-stat__hash">
              Last contact {timeAgo(stats.internationalLastSeen)}
              {stats.internationalLastCountry && ` (${stats.internationalLastCountry})`}
            </span>}
          </StatCard>
        </div> : !current?.failed && privacyGeneration > 0 &&
          <LoadingIndicator label="Loading network counts…" variant="block" />}
      </div>
    </section>
  );
};
