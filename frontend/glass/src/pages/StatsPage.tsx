import { Link, useSearchParams } from 'react-router';
import { useRuntimeFeatures } from '../config/runtimeFeatures.js';
import { getCurrentSite } from '../config/site.js';
import { useInventory, useStatsPageData } from '../hooks/useStatsPageData.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import { NavigationIcon } from './shared/SiteNavigation.js';
import { SitePageHeader } from './shared/SitePageHeader.js';
import { StatsContent } from './StatsContent.js';
import { StatisticsArchive } from './StatisticsArchive.js';
import { ArchivedTrafficHistory } from './AnalyticsPanel.js';
import { archivedTraffic } from './statsWindow.js';
import './stats-page.css';
import './analytics-panel.css';

function ScopedStats({ scope }: { scope: PublicScope }) {
  const snapshot = useStatsPageData(scope);
  const inventory = useInventory(scope);
  return <StatsContent snapshot={snapshot} inventory={inventory}/>;
}

const sources = [
  { id: 'network', label: 'DEV network' },
  { id: 'archive', label: 'Archive · 6–7 Dec' },
  { id: 'daily', label: 'Archive · 10–13 Dec' },
  { id: 'example', label: 'Example data' },
];

export function StatsPage() {
  const [params, setParams] = useSearchParams();
  const source = sources.find(option => option.id === params.get('source'))?.id ?? 'network';
  const site = getCurrentSite();
  const { privacyGeneration } = useRuntimeFeatures();
  const scope = { network: site.networkFilter ?? site.network, privacyGeneration };
  function changeSource(id: string) {
    const next = new URLSearchParams(params);
    next.set('source', id);
    next.delete('asOf');
    next.delete('hour');
    if (id === 'archive' || id === 'daily') next.delete('tab');
    setParams(next, { replace: true, preventScrollReset: true });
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
          {source === 'example' && <p>Simulated traffic · 1–7 December 2026 · UTC</p>}
          {source === 'archive' && <p>Archive · {archivedTraffic.label}</p>}
        </div>
        <label>Source
          <select aria-label="Statistics source" value={source} onChange={e => changeSource(e.target.value)}>
            {sources.map(({id, label}) => <option key={id} value={id}>{label}</option>)}
          </select>
        </label>
      </div>
      {source === 'archive' ? <ArchivedTrafficHistory/> :
        source === 'daily' ? <StatisticsArchive/> :
        source === 'example' ? <StatsContent example/> :
        scopeIsReady(scope) ? <ScopedStats key={scopeKey(scope)} scope={scope}/> : (
          <div className="stats-page__request-state" role="status">
            <p>Network statistics are unavailable.</p>
            <button type="button" onClick={() => window.location.reload()}>Retry</button>
          </div>
        )}
    </div>
  );
}
