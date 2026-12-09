import { useEffect, useState } from 'react';
import { getSiteNavigation, matchingSiteDestinations } from '../../config/siteNavigation.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { fetchJson } from '../../utils/api.js';
import { DestinationLink } from '../shared/SiteNavigation.js';

function isSpamSummary(value: unknown): value is { activeIncidents: number } {
  return !!value && typeof value === 'object' && 'activeIncidents' in value
    && Number.isSafeInteger(value.activeIncidents) && Number(value.activeIncidents) >= 0;
}

export default function ExplorePage() {
  const { privacyGeneration } = useRuntimeFeatures();
  const [groups] = useState(() => getSiteNavigation().slice(1));
  const [query, setQuery] = useState('');
  const [activeIncidents, setActiveIncidents] = useState(0);
  const results = matchingSiteDestinations(groups, query);

  useEffect(() => {
    setActiveIncidents(0);
    const controller = new AbortController();
    fetchJson('/api/spam/messages/status', { signal: controller.signal }, { maxBytes: 64 * 1024, validate: isSpamSummary })
      .then(value => { if (!controller.signal.aborted) setActiveIncidents(value?.activeIncidents ?? 0); })
      .catch(() => {});
    return () => controller.abort();
  }, [privacyGeneration]);

  return <div className="site-content site-explore">
    <header className="site-workspace-title">
      <div>
        <h1>Explore UK Mesh</h1>
        <p>Find a network tool, radio guide or operator page.</p>
      </div>
      <label className="site-explore__filter">
        <span>Filter pages</span>
        <input type="search" value={query} onChange={event => setQuery(event.target.value)} placeholder="Try repeater, radio or stats" />
      </label>
    </header>
    {results.length === 0 && <p role="status">No pages match your search.</p>}
    <div className="site-explore__sections">
      {results.map(group => <section key={group.label}>
        <h2>{group.label}</h2>
        <ul>
          {group.links.map(link => (
            <li key={link.to}><DestinationLink destination={link}>
              <strong>{link.label}{link.to === '/spam' && activeIncidents > 0 &&
                <small className="site-explore__alert">{activeIncidents} active</small>}</strong>
              <span>{link.description}</span><span aria-hidden="true">↗</span>
            </DestinationLink></li>
          ))}
        </ul>
      </section>)}
    </div>
  </div>;
}
