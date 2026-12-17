import { lazy, Suspense } from 'react';
import { Link } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { getCurrentSite } from '../config/site.js';
import { useStatsPageData } from '../hooks/useStatsPageData.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import { NavigationIcon } from './shared/SiteNavigation.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import './stats-page.css';
import './analytics-panel.css';

const StatsContent = lazy(() => import('./StatsContent.js').then(({ StatsContent: Component }) => ({ default: Component })));

function ScopedStats({ scope }: { scope: PublicScope }) {
  const snapshot = useStatsPageData(scope);
  return (
    <Suspense fallback={<LoadingIndicator label="Loading network statistics…" variant="block" />}>
      <StatsContent snapshot={snapshot} />
    </Suspense>
  );
}

export function StatsPage() {
  const site = getCurrentSite();
  const network = site.networkFilter ?? site.network;
  const { privacyGeneration } = useRuntimeFeatures();
  const scope = { network, privacyGeneration };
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
      {scopeIsReady(scope) ? <ScopedStats key={scopeKey(scope)} scope={scope} /> : (
        <div className="stats-page__request-state" role="status">
          <p>Network statistics are unavailable.</p>
          <button type="button" onClick={() => window.location.reload()}>Retry</button>
        </div>
      )}
    </div>
  );
}
