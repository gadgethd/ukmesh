import { useEffect, useRef, useState } from 'react';
import { Link, NavLink, Outlet, useLocation, useMatch } from 'react-router';

type SiteLayoutProps = {
  brandName: string;
  footerName: string;
  appUrl: string;
  embeddedTools?: boolean;
};

const COOKIE_CONSENT_KEY = 'meshcore-cookie-consent-v1';
const paperPages = new Set(['/', '/explore', '/install', '/docs', '/contact', '/open-source', '/privacy']);

export function SiteLayout({ brandName, footerName, appUrl, embeddedTools }: SiteLayoutProps) {
  const statisticsRoute = useMatch('/stats');
  const { pathname, hash } = useLocation();
  const previousPage = useRef(pathname);
  const mainRef = useRef<HTMLElement>(null);
  useEffect(() => {
    if (previousPage.current === pathname) return;
    previousPage.current = pathname;
    if (hash) return;
    window.scrollTo(0, 0);
    mainRef.current?.focus({ preventScroll: true });
  }, [pathname, hash]);
  const paper = paperPages.has(pathname.replace(/\/+$/, '') || '/');
  const [cookieConsent, setCookieConsent] = useState(() => {
    try { return localStorage.getItem(COOKIE_CONSENT_KEY) === '1'; }
    catch { return false; }
  });

  const acceptCookies = () => {
    try { localStorage.setItem(COOKIE_CONSENT_KEY, '1'); }
    catch { /* Storage is optional. */ }
    setCookieConsent(true);
  };

  return (
    <div className={paper ? 'site-layout site-layout--paper' : 'site-layout'}>
      <a href="#site-main" className="ui-skip-link">Skip to content</a>
      <header className="site-header">
        <div className="site-content site-header__inner">
          <Link to="/" className="site-header__brand">
            <img src="/favicon.svg" alt="" width={30} height={30} />
            {brandName}
          </Link>
          <nav className="site-nav" aria-label="Main navigation">
            {embeddedTools
              ? <NavLink to="/live-map">Live map</NavLink>
              : <a href={appUrl} aria-label="Live Map (external app)">Live map</a>}
            <NavLink to="/feed" end={Boolean(embeddedTools)}>{embeddedTools ? 'Chats' : 'Feed'}</NavLink>
            {embeddedTools && <NavLink to="/feed/packets">Packets</NavLink>}
            <NavLink to="/explore">Explore</NavLink>
            <NavLink to="/install">Setup</NavLink>
            <NavLink to="/login" aria-label="Owner portal" className="site-nav__owner">Owner <span>portal</span></NavLink>
          </nav>
        </div>
      </header>

      <main ref={mainRef} className={statisticsRoute ? 'site-main site-main--statistics' : 'site-main'} id="site-main" tabIndex={-1}>
        <Outlet />
      </main>

      <footer className="site-footer">
        <div className="site-content site-footer__inner">
          <strong>{footerName}</strong>
          <nav aria-label="About UK Mesh">
            <a href="https://meshcore.gg/" target="_blank" rel="noopener noreferrer">Discord</a>
            <Link to="/contact">Contact</Link>
            <Link to="/open-source">Open source</Link>
            <Link to="/privacy">Privacy</Link>
          </nav>
        </div>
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
}
