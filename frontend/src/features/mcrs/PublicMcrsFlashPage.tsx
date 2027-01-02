import { Link, Navigate, useLocation } from 'react-router';
import { OperatorRegistrationForm } from '../../components/ObserverRegistrationForm.js';
import { SitePageHeader } from '../../pages/shared/SitePageHeader.js';
import { GuidedEntry } from './guided/Entry.js';
import { hasGuidedFlasher } from './guidedEnabled.js';
import './mcrs-flash.css';

// Keep the conventional DEV password writer and the migration rehearsal out of
// the public bundle. Manual requests are reviewed by an operator.
export default function PublicMcrsFlashPage() {
  const mode = new URLSearchParams(useLocation().search).get('mode');
  if (!hasGuidedFlasher()) return <Navigate to="/install#mqtt-registration" replace />;
  if (mode === 'link') return <Navigate to="/login?view=link-repeater" replace />;
  if (mode === 'manual') return <div className="site-content mcrs-page">
    <SitePageHeader title="Manual registration" subtitle="Radio setup" />
    <header className="mcrs-header">
      <Link to="/install">Installation guides</Link>
      <p>Setting up an MCRS repeater over USB? <Link to="/flash">Use signed registration</Link>.</p>
    </header>
    <OperatorRegistrationForm />
  </div>;
  const initial = mode === 'update' || mode === 'register' || mode === 'remote' ? mode : 'home';
  return <GuidedEntry key={initial} initial={initial} />;
}

export function LinkSignedRepeater({ onReturnToOwner }: { onReturnToOwner: () => void }) {
  return hasGuidedFlasher() ? <GuidedEntry initial="link" onReturnToOwner={onReturnToOwner} /> : null;
}
