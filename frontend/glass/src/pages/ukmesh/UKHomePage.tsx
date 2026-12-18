import lastHeard from './recent-records.json';
import './overview.css';
import {SitePageHeader} from '../shared/SitePageHeader.js';
import {OverviewArchive} from './OverviewArchive.js';
import {NavigationIcon} from '../shared/SiteNavigation.js';
import React, { useState } from 'react';
import { Link } from 'react-router';
import { LiveStatsSection } from '../../components/LiveStatsSection.js';
import { getCurrentSite } from '../../config/site.js';
import { fetchJson, withScopeParams } from '../../utils/api.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { scopeKey } from '../../utils/scope.js';

import HomeRepeaterSearch from './HomeRepeaterSearch.js';

type RecentSummary = { packet_hash: string; time: string; packet_type?: number | null };
const packetNames: Readonly<Record<number, string>> = {
  0: 'Request', 1: 'Response', 2: 'Direct message', 3: 'Acknowledgement',
  4: 'Node advert', 5: 'Channel message', 6: 'Channel data', 8: 'Route information', 9: 'Trace',
};
const eventTime = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: 'UTC' });
function isRecentSummaries(value: unknown): value is RecentSummary[] {
  return Array.isArray(value) && value.length <= 5 && value.every(row => row && typeof row === 'object'
    && typeof row.packet_hash === 'string' && typeof row.time === 'string' && Number.isFinite(Date.parse(row.time))
    && (row.packet_type == null || Number.isSafeInteger(row.packet_type)));
}

export const UKHomePage: React.FC = () => {
  const site = getCurrentSite();
  const { privacyGeneration } = useRuntimeFeatures();
  const scope = { network: site.networkFilter, observer: undefined, privacyGeneration };
  const key = scopeKey(scope);
  const [recentResult, setRecentResult] = useState<{ key: string; packets?: RecentSummary[]; failed: boolean }>();
  const snapshot = recentResult?.key === key ? recentResult : undefined;
  const recent = privacyGeneration < 1 ? null
    : snapshot?.packets ?? (snapshot?.failed ? null : undefined);
  const refreshRecent = useVisibilityPoll(async signal => {
    const packets = await fetchJson(
      withScopeParams('/api/packets/recent?limit=5', {
        network: site.networkFilter,
        observer: undefined,
      }),
      { signal },
      { maxBytes: 256 * 1024, timeoutMs: 12_000, validate: isRecentSummaries },
    );
    if (!signal.aborted) setRecentResult({ key, packets, failed: false });
  }, {
    scopeKey: key,
    enabled: privacyGeneration > 0,
    intervalMs: 60_000,
    timeoutMs: 12_000,
    onError: () => setRecentResult(prior => ({ key, packets: prior?.key === key ? prior.packets : undefined, failed: true })),
  });

  const mapHref = site.embeddedTools ? '/live-map' : site.appUrl;
  return (
    <div className="oh-home">
      <SitePageHeader title="Home" subtitle="UK Mesh · DEV"/>
      <header className="oh-title">
        <h2>Network overview</h2>
        <div className="oh-actions">
          <HomeRepeaterSearch scope={scope}/>
          <Link className="site-btn site-btn--primary" to={mapHref}><NavigationIcon name="map"/>Live map</Link>
        </div>
      </header>
      <div className="oh-current">
        <LiveStatsSection network={scope.network} observer={scope.observer} />
      </div>
      <OverviewArchive>
        <section className="oh-panel oh-recent" aria-labelledby="recent-packets">
          <div className="oh-head">
            <h2 id="recent-packets">Recent activity</h2>
            <Link to="/feed/packets">Packets <span aria-hidden="true">→</span></Link>
          </div>
          <div className="mesh-home__packet-readout">
            {recent?.length ? <ul className="mesh-home__events">
              {recent.map(packet => (
                <li key={`${packet.packet_hash}:${packet.time}`} data-packet-type={packet.packet_type}>
                  <span>{packetNames[packet.packet_type ?? -1] ?? 'Radio packet'}</span>
                  <time dateTime={packet.time}>{eventTime.format(new Date(packet.time))} UTC</time>
                </li>
              ))}
            </ul> : null}
            {recent === undefined && <p role="status">Loading recent activity…</p>}
            {recent?.length === 0 && <>
              <p>Archive · 13 Dec 2026 · UTC</p>
              <ul className="mesh-home__events">
                {lastHeard.map(site=><li key={site.index}>
                  <Link to={'/repeater?record='+site.index}>{site.name}</Link>
                  <time>{site.lastHeard}</time>
                </li>)}
              </ul>
            </>}
            {(recent === null || snapshot?.failed) && <div role="status">
              <p>{recent ? 'Showing the last snapshot. The latest refresh failed.' : 'Recent activity is unavailable.'}</p>
              <button type="button" className="site-btn site-btn--ghost"
                onClick={() => privacyGeneration < 1 ? window.location.reload() : refreshRecent()}>Retry packets</button>
            </div>}
            {recent && recent.length>0 && !snapshot?.failed && <p className="mesh-home__activity-note">Updated every minute</p>}
          </div>
        </section>
      </OverviewArchive>
    </div>
  );
};
