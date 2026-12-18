import { SitePageHeader } from '../shared/SitePageHeader.js';
import { scopeKey as publicScopeKey } from '../../utils/scope.js';
import { CompanionRanking } from '../CompanionRanking.js';
import { CompanionArchive } from '../HistoricalActivity.js';
import '../analytics-panel.css';
import { Readouts, utcTime } from '../AnalyticsPanel.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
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

  const total=entries.reduce((sum, entry)=>sum+entry.message_count,0);
  const recent=entries.reduce((t,entry)=>Math.max(t, Date.parse(entry.last_message_at)||0),0);

  return (
    <>
      <SitePageHeader title="Companion activity" subtitle="Analysis" />
      <div className="site-content mesh-width companion-page analysis-view">
        <header className="analysis-head">
          <div>
            <h2>Public channel activity</h2>
            <p>Last 24 hours · Duplicate receptions count once.</p>
          </div>
          <Link className="site-btn site-btn--ghost" to="/feed">Open chats →</Link>
        </header>
        {(failed || privacyGeneration < 1) && <div role="alert" className="analysis-panel">
          <p>{lastUpdated ? 'Showing the last activity update. The latest refresh failed.' : 'Companion activity is unavailable.'}</p>
          <button className="site-btn site-btn--ghost" type="button"
            onClick={() => privacyGeneration < 1 ? window.location.reload() : retry()}>Retry companion activity</button>
        </div>}
        {privacyGeneration > 0 && loading && <LoadingIndicator label="Loading companion activity..." variant="block" />}
        <div className="analysis-body">
        {privacyGeneration > 0 && lastUpdated && <>
          <Readouts values={[
            ['Public senders',entries.length],['Messages listed',total],
            ['Most from one sender',entries[0]?.message_count??'—'],
            ['Last message',recent?timeAgo(new Date(recent).toISOString()):'—'],
          ]}/>
          {entries.length ? <div className="analysis-split">
            <CompanionRanking rows={entries} updated={utcTime(lastUpdated.getTime())} liveCount={liveCount}/>
            <section className="analysis-panel">
              <h3>How counting works</h3>
              <ul className="analysis-guide">
                <li><NavigationIcon name="radio"/><div><b>Send a public message</b><p>Use a companion radio on a public MeshCore channel.</p></div></li>
                <li><NavigationIcon name="signal"/><div><b>Observers report reception</b><p>More than one observer may hear the same packet.</p></div></li>
                <li><NavigationIcon name="stats"/><div><b>One message counts once</b><p>UK Mesh groups duplicate reports by packet hash.</p></div></li>
              </ul>
              <Link to={observerRegistrationLink()}>Register an observer →</Link>
            </section>
          </div> : <div>
            <div className="analysis-empty">
              <div><strong>No public companion messages in the last 24 hours.</strong>
                <p>Updated {utcTime(lastUpdated.getTime())} · Checks every minute</p></div>
              <Link to="/health-check">Check your connection →</Link>
            </div>
            <CompanionArchive/>
          </div>}
        </>}
        {(!lastUpdated && (failed || privacyGeneration < 1)) && <CompanionArchive/>}
        </div>
      </div>
    </>
  );
};
