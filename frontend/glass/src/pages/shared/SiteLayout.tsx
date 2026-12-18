import '../workspace-nav.css';
import './liquidGlass.css';
import {attachGlass} from './liquidGlass.js';
import { Suspense, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Link, NavLink, Outlet, useLocation, useMatch } from 'react-router';
import { getSiteNavigation } from '../../config/siteNavigation.js';
import { MobileSiteNavigation, NavigationIcon, SiteNavigation, SitePageFinder } from './SiteNavigation.js';

type SiteLayoutProps = {
  brandName: string;
};

const COOKIE_CONSENT_KEY = 'meshcore-cookie-consent-v1';

function GlassBackground(){
  const layer=useRef<HTMLDivElement>(null);
  useEffect(()=>{
    const el=layer.current;
    if(!el)return;
    let visible=true;
    const refresh=()=>el.toggleAttribute('data-rest',document.hidden||!visible);
    const watch=new IntersectionObserver(([entry])=>{visible=entry.isIntersecting;refresh()});
    watch.observe(el);
    document.addEventListener('visibilitychange',refresh);
    return ()=>{watch.disconnect();document.removeEventListener('visibilitychange',refresh)};
  },[]);
  return <div ref={layer} className="sky-drift" aria-hidden="true"/>;
}
export function SiteLayout({ brandName }: SiteLayoutProps) {
  useEffect(() => attachGlass(document), []);
  const statisticsRoute = useMatch('/stats');
  const { pathname, search, hash } = useLocation();
  const [groups] = useState(getSiteNavigation);
  const [headerSlot, setHeaderSlot] = useState<HTMLDivElement | null>(null);
  const destinations = groups.flatMap(group => group.links);
  const page = destinations.find(link => link.to === pathname);
  const active = destinations.find(link => link.to === pathname + search + hash) ?? page;
  const previousPage = useRef(pathname);
  const mainRef = useRef<HTMLElement>(null);
  useLayoutEffect(() => {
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
      <a href={pathname + search + '#site-main'} className="ui-skip-link" onClick={event => {
        // Skipping the navigation must preserve the selected repeater or guide.
        if (!mainRef.current || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        mainRef.current.focus({ preventScroll: true });
        mainRef.current.scrollTop = 0;
        window.scrollTo(0, 0);
      }}>Skip to content</a>
      <header className="site-header">
        <div className="site-header__inner">
          <Link to="/" className="site-header__brand" aria-label={`${brandName} home`}>
            <img src="/favicon.svg" alt="" width={30} height={30} />
            <span>{brandName}</span>
          </Link>
          <div ref={setHeaderSlot} className="site-header__page" />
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
        {!['/live-map','/feed','/feed/packets'].includes(pathname) && <GlassBackground/>}
        <Suspense fallback={<div className="site-route-loading" role="status">Opening {page?.label ?? 'page'}…</div>}>
          <Outlet context={headerSlot} />
        </Suspense>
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
