import './home-overview.css';
import React, { lazy, Suspense, useState } from 'react';
import { Link } from 'react-router';
import { LiveStatsSection } from '../../components/LiveStatsSection.js';
import { getCurrentSite, observerRegistrationLink } from '../../config/site.js';
import { fetchJson, withScopeParams } from '../../utils/api.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { useVisibilityPoll } from '../../hooks/useVisibilityPoll.js';
import { scopeKey } from '../../utils/scope.js';

const HomeRepeaterSearch = lazy(() => import('./HomeRepeaterSearch.js'));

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
  const scope = { network: site.networkFilter, observer: site.observerId, privacyGeneration };
  const key = scopeKey(scope);
  const [searchOpen, setSearchOpen] = useState(false);
  const [recentResult, setRecentResult] = useState<{ key: string; packets?: RecentSummary[]; failed: boolean }>();
  const snapshot = recentResult?.key === key ? recentResult : undefined;
  const recent = privacyGeneration < 1 ? null
    : snapshot?.packets ?? (snapshot?.failed ? null : undefined);
  const refreshRecent = useVisibilityPoll(async signal => {
    const packets = await fetchJson(
      withScopeParams('/api/packets/recent?limit=5', {
        network: site.networkFilter,
        observer: site.observerId,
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
    <div className="site-content mesh-home">
      <header className="site-workspace-title mesh-home__header">
        <div>
          <h1>UK Mesh Network</h1>
          <p>Off-grid radio messaging across the UK. See what the mesh has heard, find a repeater and get your radio on air.</p>
          <a className="mesh-home__intro-link" href="#how-meshcore-works">How MeshCore works <span aria-hidden="true">↓</span></a>
        </div>
        <div className="site-workspace-title__actions">
          <button type="button" className="site-btn site-btn--ghost" aria-expanded={searchOpen} aria-controls="home-repeater-search"
            onClick={() => setSearchOpen(open => !open)}>Find a repeater</button>
          <Link className="site-btn site-btn--primary" to={mapHref}>Open live map <span aria-hidden="true">↗</span></Link>
        </div>
      </header>
      <div className="site-home__lookup" id="home-repeater-search" hidden={!searchOpen}>
        {searchOpen && <Suspense fallback={<p role="status">Opening repeater search…</p>}>
          <HomeRepeaterSearch scope={scope} />
        </Suspense>}
      </div>

      <div className="mesh-home__grid">
        <LiveStatsSection network={scope.network} observer={scope.observer} />
        <section className="mesh-home__activity" aria-labelledby="recent-packets">
          <div className="mesh-home__panel-head">
            <h2 id="recent-packets">Recent network activity</h2>
            <Link to="/feed/packets">View packets <span aria-hidden="true">↗</span></Link>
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
            {recent?.length === 0 && <p>No recent public packets.</p>}
            {(recent === null || snapshot?.failed) && <div role="status">
              <p>{recent ? 'Showing the last snapshot. The latest refresh failed.' : 'Recent activity is unavailable.'}</p>
              <button type="button" className="site-btn site-btn--ghost"
                onClick={() => privacyGeneration < 1 ? window.location.reload() : refreshRecent()}>Retry packets</button>
            </div>}
            {recent && !snapshot?.failed && <p className="mesh-home__activity-note">Refreshes every minute while visible.</p>}
          </div>
        </section>
      </div>

      <section className="mesh-home__explain" aria-labelledby="how-meshcore-works">
        <div>
          <h2 id="how-meshcore-works">How MeshCore works</h2>
          <p>MeshCore is open-source software that lets small radios send short messages using LoRa, a low-power radio technology. Many radios pair with a phone, and the message travels by radio without mobile service or Wi-Fi.</p>
          <p>Volunteer observers send copies of the radio traffic they hear to UK Mesh over the internet. Their reports power the live views and stats here.</p>
          <a href="https://docs.meshcore.io/">Read the MeshCore docs <span aria-hidden="true">↗</span></a>
          <Link to="/regions">Browse regions <span aria-hidden="true">↗</span></Link>
        </div>
        <ol className="mesh-home__relay">
          <li><strong>Your radio sends</strong><span>Write a message in the MeshCore app paired with your radio.</span></li>
          <li><strong>Repeaters relay</strong><span>Each hop can carry the message beyond the range of the sender.</span></li>
          <li><strong>The other radio receives</strong><span>The recipient reads the message on their connected device.</span></li>
        </ol>
      </section>

      <section className="mesh-home__start" aria-labelledby="home-operator">
        <h2 id="home-operator">Get on air</h2>
        <nav className="mesh-home__choices" aria-label="Get on air">
          <Link to="/install"><strong>Set up a radio</strong><span>Install MeshCore and select the UK radio settings.</span><span aria-hidden="true">↗</span></Link>
          <Link to={observerRegistrationLink()}><strong>Run an observer</strong><span>Register a repeater to send packets to UK Mesh.</span><span aria-hidden="true">↗</span></Link>
          <Link to="/health-check"><strong>Test a radio</strong><span>See which observers heard your test message.</span><span aria-hidden="true">↗</span></Link>
        </nav>
      </section>
    </div>
  );
};
