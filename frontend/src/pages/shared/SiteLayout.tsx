import { useEffect, useRef, useState } from 'react';
import { Link, NavLink, Outlet, useLocation, useMatch } from 'react-router';
import { getSiteNavigation } from '../../config/siteNavigation.js';
import { NavigationIcon, SiteNavigation, SitePageFinder } from './SiteNavigation.js';

type SiteLayoutProps = {
  brandName: string;
  footerName: string;
};

const COOKIE_CONSENT_KEY = 'meshcore-cookie-consent-v1';

export function SiteLayout({ brandName, footerName }: SiteLayoutProps) {
  const statisticsRoute = useMatch('/stats');
  const { pathname, search, hash } = useLocation();
  const [groups] = useState(getSiteNavigation);
  const destinations = groups.flatMap(group => group.links);
  const page = destinations.find(link => link.to === pathname);
  const active = destinations.find(link => link.to === pathname + search + hash) ?? page;
  const section = groups.find(group => active && group.links.includes(active))?.label;
  const previousPage = useRef(pathname);
  const mainRef = useRef<HTMLElement>(null);
  useEffect(() => {
    if (previousPage.current === pathname) return;
    previousPage.current = pathname;
    if (hash) return;
    window.scrollTo(0, 0);
    mainRef.current?.focus({ preventScroll: true });
  }, [pathname, hash]);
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
    <div className="site-layout">
      <a href="#site-main" className="ui-skip-link">Skip to content</a>
      <header className="site-header">
        <div className="site-header__inner">
          <Link to="/" className="site-header__brand" aria-label={`${brandName} home`}>
            <img src="/favicon.svg" alt="" width={30} height={30} />
            {brandName}
          </Link>
          {active && <span className="site-header__location" aria-hidden="true">{section} <span>/</span> {active.label}</span>}
          <div className="site-header__actions">
            <SitePageFinder groups={groups} />
            <NavLink to="/login" aria-label="Owner portal" className="site-header__owner">
              <NavigationIcon name="owner" /><span>Owner portal</span>
            </NavLink>
          </div>
        </div>
      </header>
      <SiteNavigation groups={groups} active={page ?? active} />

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
