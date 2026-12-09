import './home-overview.css';
import React, { lazy, Suspense, useEffect, useState } from 'react';
import { Link } from 'react-router';
import { LiveStatsSection } from '../../components/LiveStatsSection.js';
import { getCurrentSite, observerRegistrationLink } from '../../config/site.js';
import { fetchJson, withScopeParams } from '../../utils/api.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { scopeKey } from '../../utils/scope.js';

const HomeRepeaterSearch = lazy(() => import('./HomeRepeaterSearch.js'));

type RecentSummary = { packet_hash: string; time: string; packet_type?: number | null };
const packetNames: Readonly<Record<number, string>> = {
  0: 'Request', 1: 'Response', 2: 'Direct message', 3: 'Acknowledgement',
  4: 'Repeater advert', 5: 'Channel message', 6: 'Channel data', 8: 'Route information', 9: 'Trace',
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
  const [recentAttempt, setRecentAttempt] = useState(0);
  const [recentResult, setRecentResult] = useState<{ key: string; attempt: number; packets: RecentSummary[] | null }>();
  const recent = privacyGeneration < 1 ? null
    : recentResult?.key === key && recentResult.attempt === recentAttempt ? recentResult.packets : undefined;

  useEffect(() => {
    if (privacyGeneration < 1) return;
    const controller = new AbortController();
    void fetchJson(
      withScopeParams('/api/packets/recent?limit=5', {
        network: site.networkFilter,
        observer: site.observerId,
      }),
      { signal: controller.signal },
      { maxBytes: 256 * 1024, validate: isRecentSummaries },
    )
      .then((packets) => { if (!controller.signal.aborted) setRecentResult({ key, attempt: recentAttempt, packets }); })
      .catch(() => { if (!controller.signal.aborted) setRecentResult({ key, attempt: recentAttempt, packets: null }); });
    return () => controller.abort();
  }, [key, recentAttempt, privacyGeneration, site.networkFilter, site.observerId]);

  const mapHref = site.embeddedTools ? '/live-map' : site.appUrl;
  const lastEvent = recent?.[0];

  return (
    <div className="site-content mesh-home">
      <header className="site-workspace-title">
        <div>
          <h1>UK Mesh Network</h1>
          <p>Follow MeshCore traffic, find repeaters and get your radio on air.</p>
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
        <section className="mesh-home__map-panel" aria-labelledby="home-coverage">
          <div className="mesh-home__panel-head">
            <h2 id="home-coverage">UK map</h2>
            <Link to="/regions">Browse regions <span aria-hidden="true">↗</span></Link>
          </div>
          <Link className="mesh-home__map-view" to={mapHref} aria-label="Open the live coverage map">
            <img className="mesh-home__map" src="/basemap/uk-overview.webp" alt="" width={920} height={650} fetchPriority="high" />
            <span className="mesh-home__map-open" aria-hidden="true">View map ↗</span>
          </Link>
        </section>

        <div className="mesh-home__readings">
          <section className="mesh-home__activity" aria-labelledby="recent-packets">
            <div className="mesh-home__panel-head">
              <h2 id="recent-packets">Recent network activity</h2>
              <Link to="/feed/packets">View packets <span aria-hidden="true">↗</span></Link>
            </div>
            <div className="mesh-home__packet-readout">
              {lastEvent && <p className="mesh-home__timestamp">Latest observation <time dateTime={lastEvent.time}>{eventTime.format(new Date(lastEvent.time))} UTC</time></p>}
              {recent?.length ? <ul className="mesh-home__events">
                {recent.map(packet => (
                  <li key={`${packet.packet_hash}:${packet.time}`}>
                    <span>{packetNames[packet.packet_type ?? -1] ?? 'Radio packet'}</span>
                    <time dateTime={packet.time}>{eventTime.format(new Date(packet.time))}</time>
                  </li>
                ))}
              </ul> : null}
              {recent === undefined && <p role="status">Loading recent activity…</p>}
              {recent === null && <div role="status"><p>Recent activity is unavailable.</p><button type="button"
                className="site-btn site-btn--ghost" onClick={() => {
                  if (privacyGeneration < 1) window.location.reload();
                  else setRecentAttempt(value => value + 1);
                }}>Retry packets</button></div>}
              {recent?.length === 0 && <p>No recent public packets.</p>}
            </div>
          </section>

          <LiveStatsSection network={scope.network} observer={scope.observer} />
          <section className="mesh-home__start" aria-labelledby="home-operator">
            <h2 id="home-operator">Get on air</h2>
            <nav className="mesh-home__choices" aria-label="Get on air">
              <Link to="/install"><strong>Set up a radio</strong><span>Install MeshCore and select the UK radio settings.</span><span aria-hidden="true">↗</span></Link>
              <Link to={observerRegistrationLink()}><strong>Run an observer</strong><span>Register a repeater to send packets to UK Mesh.</span><span aria-hidden="true">↗</span></Link>
              <Link to="/health-check"><strong>Test a radio</strong><span>See which observers heard your test message.</span><span aria-hidden="true">↗</span></Link>
            </nav>
          </section>
        </div>
      </div>
    </div>
  );
};
