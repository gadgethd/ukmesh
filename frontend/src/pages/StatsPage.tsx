import { lazy, Suspense } from 'react';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { getCurrentSite } from '../config/site.js';
import { useStatsPageData } from '../hooks/useStatsPageData.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import './stats-page.css';
import './path-modal.css';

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
  const { networkFilter: network, observerId: observer } = getCurrentSite();
  const { privacyGeneration } = useRuntimeFeatures();
  const scope = { network, observer, privacyGeneration };
  return (
    <div className="stats-page site-content">
      <h1>Network statistics</h1>
      {scopeIsReady(scope) ? <ScopedStats key={scopeKey(scope)} scope={scope} /> : (
        <div className="stats-page__request-state" role="status">
          <p>Network statistics are unavailable.</p>
          <button type="button" onClick={() => window.location.reload()}>Retry</button>
        </div>
      )}
    </div>
  );
}
