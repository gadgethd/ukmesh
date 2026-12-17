import { Link, useSearchParams } from 'react-router';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { getCurrentSite } from '../config/site.js';
import { useStatsPageData } from '../hooks/useStatsPageData.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import { NavigationIcon } from './shared/SiteNavigation.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { StatsContent } from './StatsContent.js';
import './stats-page.css';
import './analytics-panel.css';

function ScopedStats({ scope }: { scope: PublicScope }) {
  const snapshot = useStatsPageData(scope);
  return <StatsContent snapshot={snapshot} />;
}

export function StatsPage() {
  const [params, setParams] = useSearchParams();
  const live = params.get('source') === 'network';
  const site = getCurrentSite();
  const { privacyGeneration } = useRuntimeFeatures();
  const scope = { network: site.networkFilter ?? site.network, privacyGeneration };
  function changeSource(network: boolean) {
    const next = new URLSearchParams(params);
    if (network) next.set('source', 'network');
    else next.delete('source');
    setParams(next, { replace: true });
  }

  return (
    <div className="stats-page site-content mesh-width analysis-view">
      <SitePageHeader title="Network statistics" subtitle="Analysis">
        <Link className="site-btn site-btn--ghost" to="/feed/packets" aria-label="View packets" title="View packets">
          <NavigationIcon name="packets" />
        </Link>
        <Link className="site-btn site-btn--ghost" to="/topology" aria-label="Open topology" title="Open topology">
          <NavigationIcon name="topology" />
        </Link>
      </SitePageHeader>
      <div className="analysis-head">
        <div>
          <h2>Network totals</h2>
          <p>{live ? 'DEV network' : 'Simulated traffic · 1–7 December 2026'}</p>
        </div>
        <div className="analysis-switch" role="group" aria-label="Statistics source">
          <button type="button" aria-pressed={!live} onClick={() => changeSource(false)}>Example data</button>
          <button type="button" aria-pressed={live} onClick={() => changeSource(true)}>DEV network</button>
        </div>
      </div>
      {!live ? <StatsContent /> : scopeIsReady(scope) ? <ScopedStats key={scopeKey(scope)} scope={scope} /> : (
        <div className="stats-page__request-state" role="status">
          <p>Network statistics are unavailable.</p>
          <button type="button" onClick={() => window.location.reload()}>Retry</button>
        </div>
      )}
    </div>
  );
}
