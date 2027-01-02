import { SitePageHeader } from './shared/SitePageHeader.js';
import { hasMcrsFlasher } from '../config/site.js';
import './docs-pages.css';
import './owner-portal.css';
import './owner/owner-reading.css';
import './radio-journey.css';
import { NavigationIcon } from './shared/SiteNavigation.js';
import { hasGuidedFlasher } from '../features/mcrs/guidedEnabled.js';
import React from 'react';
import { Link, useSearchParams } from 'react-router';
import { LoadingIndicator } from '../components/LoadingIndicator.js';
import { OwnerLoginSection } from '../components/owner/OwnerPortalSections.js';
import { useOwnerSession } from '../features/owner/useOwnerSession.js';

// Neither the chart library nor the map renderer is needed to sign in.
const OwnerDashboard = React.lazy(() => import('./OwnerDashboard.js'));
const LinkExistingRepeater = import.meta.env.DEV || import.meta.env.VITE_BUILD_TARGET === 'dev-website'
  ? React.lazy(() => import('../features/mcrs/LinkExistingRepeater.js').then(module => ({ default: module.LinkExistingRepeater })))
  : null;

// The preview is a separate component. No session, polling or sharing hooks
// are mounted for this route, even if the browser has an owner cookie.
const Preview = (import.meta.env.DEV || import.meta.env.VITE_BUILD_TARGET === 'dev-website')
  ? React.lazy(() => import('./owner/OwnerPreview.js')) : null;

export const OwnerPortalPage: React.FC = () => {
  const [params] = useSearchParams();
  if (Preview && params.get('view') === 'preview') {
    return <React.Suspense fallback={<LoadingIndicator label="Opening preview…" variant="block" />}>
      <Preview />
    </React.Suspense>;
  }
  return <OwnerAccount />;
};

function OwnerAccount() {
  const [params] = useSearchParams();
  const canLinkRepeater = LinkExistingRepeater !== null && hasMcrsFlasher();
  const linkingRepeater = canLinkRepeater && params.get('view') === 'link-repeater';
  const session = useOwnerSession();
  const { mqttUsername, setMqttUsername, mqttPassword, setMqttPassword, loading, submitting, error,
    dashboard, ownerSessionGeneration, ownerSessionKey, handleLogin } = session;
  return <>
    <SitePageHeader title={dashboard ? 'Repeater owner dashboard' : 'Login'} subtitle="Owner portal" />
    <div className="site-content site-prose site-prose--wide owner-field">
      {loading ? <LoadingIndicator label="Checking login session…" variant="block" /> : !dashboard ? (
        <div className={linkingRepeater ? 'radio-access radio-access--link' : 'radio-access'}>
          <div className="radio-access__info">
            {linkingRepeater ? <>
              <h2>Link a repeater</h2>
              <p>Sign in with your existing UK Mesh account. Once you verify the repeater, it will appear in My repeaters.</p>
            </> : <>
              <h2>Owner portal</h2>
              <p>{hasGuidedFlasher()?'Check reporting, follow verification and manage your linked repeaters.':'Manage the repeaters linked to your MQTT account, compare signal strength and choose where to share packets.'}</p>
              <nav aria-label="Observer help">
                {hasMcrsFlasher() && <Link to={hasGuidedFlasher()?'/flash?mode=register':'/flash?mode=manual'}><NavigationIcon name="register"/>Register an observer</Link>}
                <Link to="/docs#topic-4"><NavigationIcon name="book"/>MQTT troubleshooting</Link>
                <Link to="/health-check"><NavigationIcon name="health"/>Check radio reception</Link>
              </nav>
            </>}
          </div>
          <div className="owner-signin">
            <OwnerLoginSection guided={hasGuidedFlasher()} username={mqttUsername} password={mqttPassword} submitting={submitting} error={error}
              onUsername={setMqttUsername} onPassword={setMqttPassword} onSubmit={handleLogin} />
            {Preview && !linkingRepeater && <Link className="site-btn site-btn--ghost owner-preview-button" to="?view=preview">
              <NavigationIcon name="stats"/>Preview dashboard · read only
            </Link>}
          </div>
        </div>
      ) : (
        <React.Suspense fallback={<LoadingIndicator label={linkingRepeater ? 'Opening repeater setup…' : 'Loading repeaters…'} variant="block" />}>
          {linkingRepeater && LinkExistingRepeater
            ? <LinkExistingRepeater key={ownerSessionGeneration} account={ownerSessionKey} onReturnToOwner={session.refreshOwnerSession} />
            : <OwnerDashboard session={session} canLinkRepeater={canLinkRepeater} />}
        </React.Suspense>
      )}
    </div>
  </>;
}
