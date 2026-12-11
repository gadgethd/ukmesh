import { useEffect, useRef, useState } from 'react';
import { Link, NavLink, Outlet, useLocation, useMatch } from 'react-router';
import { getSiteNavigation } from '../../config/siteNavigation.js';
import { MobileSiteNavigation, NavigationIcon, SiteNavigation, SitePageFinder } from './SiteNavigation.js';

type SiteLayoutProps = {
  brandName: string;
};

const COOKIE_CONSENT_KEY = 'meshcore-cookie-consent-v1';

export function SiteLayout({ brandName }: SiteLayoutProps) {
  const statisticsRoute = useMatch('/stats');
  const { pathname, search, hash } = useLocation();
  const [groups] = useState(getSiteNavigation);
  const [toolSlot, setToolSlot] = useState<HTMLDivElement | null>(null);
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
            <span>{brandName}</span>
          </Link>
          {active && <span className="site-header__location" aria-hidden="true">{section} <span>/</span> {active.label}</span>}
          <div ref={setToolSlot} className="site-header__tool" />
          <div className="site-header__actions">
            <SitePageFinder groups={groups} />
            <NavLink to="/login" aria-label="Owner portal" className="site-header__owner">
              <NavigationIcon name="owner" /><span>Owner portal</span>
            </NavLink>
            <MobileSiteNavigation groups={groups} active={active} />
          </div>
        </div>
      </header>
      <SiteNavigation groups={groups} active={active} />

      <main ref={mainRef} className={statisticsRoute ? 'site-main site-main--statistics' : 'site-main'} id="site-main" tabIndex={-1}>
        <Outlet context={toolSlot} />
      </main>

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
