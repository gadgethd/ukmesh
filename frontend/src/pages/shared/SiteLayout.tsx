import React, { useEffect, useRef, useState } from 'react';
import { Link, Outlet, useLocation, useMatch } from 'react-router';
import { hopReachEnabled, observerRegistrationLink } from '../../config/site.js';
import { useRuntimeFeatures } from '../../config/runtimeFeatures.js';
import { fetchJson } from '../../utils/api.js';

type SiteLayoutProps = {
  brandName: string;
  footerName: string;
  appUrl: string;
  embeddedTools?: boolean;
};

const pageDirectory = [
  ['Network', [['/repeater', 'Repeaters'], ['/regions', 'Regions'], ['/companion', 'Companion activity']]],
  ['Radio setup', [[observerRegistrationLink(), 'Register an observer'], ['/health-check', 'Health Check'], ['/docs', 'Radio guides']]],
  ['Analysis', [['/stats', 'Statistics'], ...(hopReachEnabled ? [['/hopreach', 'HopReach'] as const] : []), ['/topology', 'Topology'], ['/tropo', 'Tropo forecast'], ['/spam', 'Spam Watch']]],
  ['UK Mesh', [['/contact', 'Contact'], ['/open-source', 'Open source'], ['/privacy', 'Privacy']]],
] as const;

function isSpamSummary(value: unknown): value is { activeIncidents: number } {
  return !!value && typeof value === 'object' && 'activeIncidents' in value
    && Number.isSafeInteger(value.activeIncidents) && Number(value.activeIncidents) >= 0;
}

export const SiteLayout: React.FC<SiteLayoutProps> = ({ brandName, footerName, appUrl, embeddedTools }) => {
  const statisticsRoute = useMatch('/stats');
  const { pathname, hash, key } = useLocation();
  const { privacyGeneration } = useRuntimeFeatures();
  const COOKIE_CONSENT_KEY = 'meshcore-cookie-consent-v1';
  const [directoryOpen, setDirectoryOpen] = useState(false);
  const directoryRef = useRef<HTMLDivElement>(null);
  const directoryTrigger = useRef<HTMLButtonElement>(null);
  const [activeSpamIncidents, setActiveSpamIncidents] = useState(0);
  const [cookieConsent, setCookieConsent] = useState<boolean>(() => {
    try {
      return localStorage.getItem(COOKIE_CONSENT_KEY) === '1';
    } catch {
      return false;
    }
  });

  const currentPath = pathname.replace(/\/+$/, '');
  const currentPage = currentPath === '/install' && hash === '#mqtt-registration' ? currentPath + hash
    : !embeddedTools && currentPath === '/feed/packets' ? '/feed'
    : currentPath;
  const renderLink = ([to, label]: readonly [string, string]) => (
    <Link key={to} to={to} className="site-nav__link" aria-current={to === currentPage ? 'page' : undefined}>
      {label}
      {to === '/spam' && activeSpamIncidents > 0 && <span className="site-nav__badge" aria-label={`${activeSpamIncidents} active incidents`}>{activeSpamIncidents}</span>}
    </Link>
  );

  useEffect(() => {
    setActiveSpamIncidents(0);
    const controller = new AbortController();
    fetchJson('/api/spam/messages/status', { signal: controller.signal }, { maxBytes: 64 * 1024, validate: isSpamSummary })
      .then((value) => setActiveSpamIncidents(Number(value?.activeIncidents ?? 0)))
      .catch(() => {});
    return () => controller.abort();
  }, [privacyGeneration]);

  useEffect(() => { setDirectoryOpen(false); }, [key]);

  useEffect(() => {
    if (!directoryOpen) return;
    const handlePointerDown = (event: PointerEvent) => {
      if (!directoryRef.current?.contains(event.target as Node)) setDirectoryOpen(false);
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      setDirectoryOpen(false);
      directoryTrigger.current?.focus();
    };
    document.addEventListener('pointerdown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [directoryOpen]);

  const acceptCookies = () => {
    try {
      localStorage.setItem(COOKIE_CONSENT_KEY, '1');
    } catch {
      // Ignore storage failures and just hide the banner for this session.
    }
    setCookieConsent(true);
  };

  return (
    <div className="site-layout site-layout--field">
      <a href="#site-main" className="ui-skip-link">Skip to content</a>
      <nav className="site-nav" aria-label="Main navigation">
        <Link to="/" className="site-nav__brand">
          <img src="/favicon.svg" alt="" width={24} height={24} />
          {brandName}
        </Link>
        <div
          ref={directoryRef}
          className="site-nav__directory"
          onBlur={event => {
            if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) setDirectoryOpen(false);
          }}
        >
          <button
            ref={directoryTrigger}
            type="button"
            className="site-nav__toggle"
            aria-controls="site-navigation"
            aria-expanded={directoryOpen}
            onClick={() => setDirectoryOpen(open => !open)}
          >
            All pages <span aria-hidden="true" />
          </button>
          <div id="site-navigation" className="site-nav__directory-pages" hidden={!directoryOpen}>
            {pageDirectory.map(([label, items]) => (
              <section key={label} className="site-nav__directory-section">
                <h2>{label}</h2>
                {items.map(renderLink)}
              </section>
            ))}
          </div>
        </div>
        <div className="site-nav__primary">
          {embeddedTools
            ? renderLink(['/live-map', 'Live map'])
            : <a href={appUrl} className="site-nav__link" aria-label="Live Map (external app)">Live map <span aria-hidden="true">↗</span></a>}
          {renderLink(['/feed', embeddedTools ? 'Chats' : 'Feed'])}
          {embeddedTools && renderLink(['/feed/packets', 'Packets'])}
          {renderLink(['/install', 'Setup'])}
          {renderLink(['/login', 'Owner portal'])}
        </div>
      </nav>

      <main className={statisticsRoute ? 'site-main site-main--statistics' : 'site-main'} id="site-main" tabIndex={-1}>
        <Outlet />
      </main>

      <footer className="site-footer">
        <span>{footerName}</span>
        <span className="site-footer__sep">·</span>
        <a href="https://meshcore.gg/" target="_blank" rel="noopener noreferrer">Discord</a>
        <span className="site-footer__sep">·</span>
        <Link to="/contact">Contact</Link>
        <span className="site-footer__sep">·</span>
        <Link to="/open-source">Open source</Link>
        <span className="site-footer__sep">·</span>
        <Link to="/privacy">Privacy</Link>
        <span className="site-footer__sep">·</span>
        {embeddedTools ? <Link to="/live-map">Live Map</Link> : <a href={appUrl}>Live Map</a>}
      </footer>

      {!cookieConsent && (
        <div className="cookie-banner" role="dialog" aria-live="polite" aria-label="Cookie notice">
          <div className="cookie-banner__body">
            <strong>Cookies and site preferences</strong>
            <p>Cookies keep you signed in and remember your preferences. <Link to="/privacy">Privacy policy</Link>.</p>
          </div>
          <button type="button" className="cookie-banner__button" onClick={acceptCookies}>Accept</button>
        </div>
      )}
    </div>
  );
};
