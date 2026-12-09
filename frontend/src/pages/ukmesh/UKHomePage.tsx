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
    <>
      <section className="mesh-home">
        <div className="site-content mesh-home__grid">
          <div className="mesh-home__intro">
            <h1>UK Mesh<br />Network</h1>
            <p>Find a nearby repeater and see what’s active on the UK MeshCore radio network.</p>
            <div className="site-home__lookup">
              {searchOpen ? <Suspense fallback={<p className="site-home__search-loading" role="status">Opening repeater search…</p>}>
                <HomeRepeaterSearch scope={scope} />
              </Suspense> : <button type="button" className="site-btn site-btn--primary"
                onClick={() => setSearchOpen(true)}>Find a repeater</button>}
            </div>
            <a className="mesh-home__setup" href="/install">Set up a radio <span aria-hidden="true">→</span></a>
          </div>

          <section className="mesh-home__activity" aria-labelledby="recent-packets">
            <img className="mesh-home__map" src="/basemap/uk-overview.webp" alt="" width={920} height={650} fetchPriority="high" />
            <a className="mesh-home__map-link" href={mapHref}>Open Live Map <span aria-hidden="true">↗</span></a>
            <div className="mesh-home__readout">
              <div className="mesh-home__activity-head">
                <h2 id="recent-packets">Recent network activity</h2>
                <Link to="/feed/packets">View packets</Link>
              </div>
              {lastEvent && <p className="mesh-home__timestamp">Latest observation <time dateTime={lastEvent.time}>{eventTime.format(new Date(lastEvent.time))} UTC</time></p>}
              {recent?.length ? <ul className="mesh-home__events">
                {recent.slice(0, 3).map(packet => (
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
        </div>
      </section>

      <nav className="mesh-home__directory" aria-label="Explore the network">
        <div className="site-content mesh-home__choices">
          <Link to="/regions"><strong>Explore the network</strong><span>Browse regions and find the repeaters serving them.</span><span aria-hidden="true">↗</span></Link>
          <Link to="/install"><strong>Set up a radio</strong><span>Flash MeshCore, pair your phone and select the UK profile.</span><span aria-hidden="true">↗</span></Link>
          <Link to={observerRegistrationLink()}><strong>Run an observer</strong><span>Register a device and send your first packet to UK Mesh.</span><span aria-hidden="true">↗</span></Link>
        </div>
      </nav>

      <LiveStatsSection network={scope.network} observer={scope.observer} />

      <section className="site-section">
        <div className="site-content site-home__join">
          <div><h2>Talk to other operators</h2><p>Compare coverage and coordinate repeater placement on the MeshCore Discord.</p></div>
          <a href="https://meshcore.gg/" target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost">Join Discord</a>
        </div>
      </section>
    </>
  );
};
