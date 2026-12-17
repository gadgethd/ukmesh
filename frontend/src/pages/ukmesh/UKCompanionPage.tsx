import { SitePageHeader } from '../shared/SitePageHeader.js';
import { scopeKey as publicScopeKey } from '../../utils/scope.js';
import '../docs-pages.css';
import '../../styles/companion.css';
import React, { useState, useEffect, useCallback, useMemo, useRef } from 'react';
import { Link } from 'react-router';
import { useWebSocket } from '../../hooks/useWebSocket.js';
import type { WSMessage } from '../../features/realtime/protocol.js';
import { LoadingIndicator } from '../../components/LoadingIndicator.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { getCurrentSite, observerRegistrationLink } from '../../config/site.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { fetchJson, withScopeParams } from '../../utils/api.js';

interface CompanionEntry {
  sender: string;
  message_count: number;
  last_message_at: string;
}

interface LivePacketData {
  packetType?: number;
  network?: string;
  payload?: {
    decrypted?: {
      sender?: string;
    };
  };
}

import { timeAgo } from '../../utils/time.js';

function isCompanionEntries(value: unknown): value is CompanionEntry[] {
  return Array.isArray(value) && value.every((entry) => (
    typeof entry === 'object'
    && entry !== null
    && typeof (entry as Record<string, unknown>)['sender'] === 'string'
    && typeof (entry as Record<string, unknown>)['message_count'] === 'number'
    && typeof (entry as Record<string, unknown>)['last_message_at'] === 'string'
  ));
}

export const UKCompanionPage: React.FC = () => {
  const site = getCurrentSite();
  const network = site.networkFilter ?? site.network;
  const observer = site.observerId;
  const { privacyGeneration } = useRuntimeFeatures();
  const requestScope = useMemo(() => ({ network, observer }), [network, observer]);
  const scopeKey = publicScopeKey({ network, observer, privacyGeneration });
  const [entries, setEntries] = useState<CompanionEntry[]>([]);
  const [failed, setFailed] = useState(false);
  const [loading, setLoading] = useState(true);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [liveCount, setLiveCount] = useState(0);
  const seenHashes = useRef(new Set<string>());

  useEffect(() => {
    setEntries([]);
    setFailed(false);
    setLoading(true);
    setLastUpdated(null);
    setLiveCount(0);
    seenHashes.current.clear();
  }, [scopeKey]);

  const retry = useVisibilityPoll(async (signal) => {
    const data = await fetchJson<CompanionEntry[]>(
      withScopeParams('/api/companion-activity', requestScope),
      { cache: 'no-store', signal },
      { timeoutMs: 15_000, maxBytes: 2 * 1024 * 1024, validate: isCompanionEntries },
    );
    if (signal.aborted) return;
    setFailed(false);
    setEntries(data.slice(0, 2_000));
    setLastUpdated(new Date());
    setLoading(false);
    // A full resync is authoritative for both the live delta and dedupe window.
    setLiveCount(0);
    seenHashes.current.clear();
  }, {
    enabled: privacyGeneration > 0,
    scopeKey: `companion-activity:${scopeKey}`,
    intervalMs: 60_000,
    timeoutMs: 15_000,
    onError: () => { setFailed(true); setLoading(false); },
  });

  const handleMessage = useCallback((msg: WSMessage) => {
    if (msg.type !== 'packet') return;
    const data = msg.data as LivePacketData & { packetHash?: string };
    if (data.packetType !== 5) return;
    const sender = data.payload?.decrypted?.sender;
    if (!sender) return;

    // Deduplicate by packet hash — multiple observers see the same packet
    const hash = data.packetHash;
    if (hash) {
      if (seenHashes.current.has(hash)) return;
      seenHashes.current.add(hash);
      if (seenHashes.current.size > 10_000) seenHashes.current.clear();
    }

    const now = new Date().toISOString();
    setEntries(prev => {
      const idx = prev.findIndex(e => e.sender === sender);
      let next: CompanionEntry[];
      if (idx >= 0) {
        next = prev.map((e, i) =>
          i === idx ? { ...e, message_count: e.message_count + 1, last_message_at: now } : e
        );
      } else {
        next = [...prev, { sender, message_count: 1, last_message_at: now }];
      }
      return next.sort((a, b) => b.message_count - a.message_count).slice(0, 2_000);
    });
    setLiveCount(n => n + 1);
  }, []);

  useWebSocket(handleMessage, requestScope, privacyGeneration, privacyGeneration > 0);

  const topCount = Math.max(1, entries[0]?.message_count ?? 1);

  return (
    <>
      <SitePageHeader title="Companion activity" subtitle="Analysis" />
      <div className="site-content mesh-width companion-page">
        <header className="mesh-intro">
          <div>
            <h2>Most active radios</h2>
            <p>Companion radios ranked by unique messages heard on public channels in the last 24 hours.</p>
          </div>
          <Link className="site-btn site-btn--ghost" to={observerRegistrationLink()}>Register an observer</Link>
        </header>
        <section aria-label="Companion radio rankings">
          {(failed || privacyGeneration < 1) && <div role="status">
            <p>{lastUpdated ? 'Showing the last activity update. The latest refresh failed.' : 'Companion activity is unavailable.'}</p>
            <button className="site-btn site-btn--ghost" type="button"
              onClick={() => privacyGeneration < 1 ? window.location.reload() : retry()}>Retry companion activity</button>
          </div>}
          {privacyGeneration > 0 && loading && (
            <LoadingIndicator label="Loading companion activity..." variant="block" />
          )}
          {privacyGeneration > 0 && !loading && !failed && entries.length === 0 && (
            <p style={{ color: 'var(--text-muted)', textAlign: 'center', padding: '48px 0' }}>No public companion messages in the last 24 hours.</p>
          )}
          {privacyGeneration > 0 && entries.length > 0 && (
            <>
              <div className="companion-leaderboard__legend" aria-label="Activity bars are relative to number one">
                <h3>Public messages</h3>
                <span>Last 24 hours</span>
              </div>
              <ol className="companion-leaderboard" aria-label="Radios by message count" tabIndex={0}>
                {entries.map((entry, i) => {
                  const barPct = 100 * entry.message_count / topCount;
                  return (
                    <li key={entry.sender} className="companion-row">
                      <span className="companion-row__rank">#{i + 1}</span>
                      <div className="companion-row__main">
                        <div className="companion-row__header">
                          <span className="companion-row__name">{entry.sender}</span>
                          <span className="companion-row__count">{entry.message_count.toLocaleString()} msgs</span>
                        </div>
                        <div className="companion-row__bar-track">
                          <div className="companion-row__bar" style={{ width: `${barPct}%` }} />
                        </div>
                      </div>
                      <span className="companion-row__last">{timeAgo(entry.last_message_at)}</span>
                    </li>
                  );
                })}
              </ol>
            </>
          )}
          {lastUpdated && (
            <p className="companion-updated">
              {liveCount > 0 && <span className="companion-updated__live">+{liveCount} live · </span>}
              Updated {timeAgo(lastUpdated.toISOString())} · refreshes every minute
            </p>
          )}
        </section>
      </div>
    </>
  );
};
