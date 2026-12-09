import { useEffect, useState } from 'react';
import { Link } from 'react-router';
import { hasMcrsFlasher, observerRegistrationLink } from '../../config/site.js';

import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { fetchJson } from '../../utils/api.js';

function isSpamSummary(value: unknown): value is { activeIncidents: number } {
  return !!value && typeof value === 'object' && 'activeIncidents' in value
    && Number.isSafeInteger(value.activeIncidents) && Number(value.activeIncidents) >= 0;
}

const destinations = [
  ['Network', [
    ['/repeater', 'Repeaters', 'Find a repeater and check its links.'],
    ['/regions', 'Regions', 'See which repeaters relay traffic in each region.'],
    ['/stats', 'Statistics', 'Review traffic, paths and signal strength.'],
    ['/companion', 'Companion activity', 'See activity from handheld and room devices.'],
  ]],
  ['Radio setup', [
    [observerRegistrationLink(), hasMcrsFlasher() ? 'Flash or register a repeater' : 'Register an observer', 'Connect a repeater to UK Mesh.'],
    ['/health-check', 'Health Check', 'See which observers heard a test message.'],
    ['/docs', 'Radio guides', 'Find settings, placement advice and troubleshooting.'],
  ]],
  ['Network tools', [
    ['/topology', 'Topology', 'Explore how repeaters link to one another.'],
    ['/tropo', 'Tropo forecast', 'Check for conditions that can extend radio range.'],
    ['/spam', 'Spam Watch', 'Review suspected repeated messages.'],
  ]],
] as const;

export default function ExplorePage() {
  const { privacyGeneration } = useRuntimeFeatures();
  const [activeIncidents, setActiveIncidents] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setActiveIncidents(0);
    fetchJson('/api/spam/messages/status', { signal: controller.signal }, { maxBytes: 64 * 1024, validate: isSpamSummary })
      .then(value => { if (!controller.signal.aborted) setActiveIncidents(value?.activeIncidents ?? 0); })
      .catch(() => {});
    return () => controller.abort();
  }, [privacyGeneration]);

  return <div className="site-content site-explore">
    <h1>Explore UK Mesh</h1>
    <div className="site-explore__sections">
      {destinations.map(([heading, links]) => <section key={heading}>
        <h2>{heading}</h2>
        <ul>
          {links.map(([to, label, description]) => (
            <li key={to}><Link to={to}>
              <strong>{label}{to === '/spam' && activeIncidents > 0 && <small className="site-explore__alert">{activeIncidents} active</small>}</strong><span>{description}</span><span aria-hidden="true">↗</span>
            </Link></li>
          ))}
        </ul>
      </section>)}
    </div>
  </div>;
}
