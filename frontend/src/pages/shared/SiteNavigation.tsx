import { useEffect, useRef, useState, type MouseEventHandler, type ReactNode } from 'react';
import { Link, useNavigate } from 'react-router';
import {
  matchingSiteDestinations, type SiteDestination, type SiteIcon, type SiteNavigationGroup,
} from '../../config/siteNavigation.js';

const strokes: Record<SiteIcon, string> = {
  home: 'm3 9 7-6 7 6v8h-5v-5H8v5H3z',
  menu: 'M3 5h14M3 10h14M3 15h14',
  map: 'm2.5 4 5-1.5 5 2 5-1.5v13l-5 1.5-5-2-5 1.5zm5-1.5v13m5-11v13',
  chat: 'M3 4h14v9H9l-4 3v-3H3zm3 4h8',
  packets: 'M3 5h7m3 0h4M3 10h4m3 0h7M3 15h10m3 0h1',
  radar: 'M17 10a7 7 0 1 1-7-7m4 7a4 4 0 1 1-4-4m0 4 6-6m-5 6a1 1 0 1 1-2 0 1 1 0 0 1 2 0z',
  signal: 'M4 15v2m4-5v5m4-9v9m4-14v14',
  radio: 'M3 10a7 7 0 0 1 14 0M6 10a4 4 0 0 1 8 0m-4 1v6m-3 0h6',
  regions: 'm2 7 8-4 8 4-8 4zm0 3 8 4 8-4M2 13l8 4 8-4',
  topology: 'M7 6h6M6 7l3 6m5-6-3 6M7 5a2 2 0 1 1-4 0 2 2 0 0 1 4 0zm10 0a2 2 0 1 1-4 0 2 2 0 0 1 4 0zm-5 10a2 2 0 1 1-4 0 2 2 0 0 1 4 0z',
  settings: 'M3 5h14m-14 5h14M3 15h14M7 3v4m6 1v4m-6 1v4',
  flash: 'M11 2 4 11h5l-1 7 8-10h-6z',
  register: 'M12 6a3 3 0 1 1-6 0 3 3 0 0 1 6 0zm-8 11v-2a5 5 0 0 1 8-4m3 1v6m-3-3h6',
  link: 'm8 12 4-4m-6 2-2 2a3 3 0 0 0 4 4l2-2m0-8 2-2a3 3 0 0 1 4 4l-2 2',
  health: 'M2 10h4l2-5 3 10 2-5h5',
  book: 'M10 6c-2-2-5-2-8-2v11c3 0 6 0 8 2 2-2 5-2 8-2V4c-3 0-6 0-8 2zm0 0v11',
  stats: 'M3 3v14h14M7 13V9m4 4V5m4 8V7',
  weather: 'M6 13a3 3 0 0 1 0-6 4 4 0 0 1 8-1 3.5 3.5 0 0 1 0 7zm2 3h7',
  activity: 'm3 15 4-5 3 2 6-7m-4 0h4v4',
  shield: 'M10 2 4 5v5c0 4 3 7 6 8 3-1 6-4 6-8V5zm0 5v4m0 3v.1',
  search: 'M13 13l4 4M14 9A5 5 0 1 1 4 9a5 5 0 0 1 10 0Z',
  owner: 'M13 6a3 3 0 1 1-6 0 3 3 0 0 1 6 0ZM4 17v-1a6 6 0 0 1 12 0v1Z',
  community: 'M11 6a3 3 0 1 1-6 0 3 3 0 0 1 6 0zM3 17v-1a5 5 0 0 1 10 0v1m0-13a2.5 2.5 0 0 1 0 5m2 3c2 1 2 3 2 5',
  mail: 'M3 5h14v10H3zm0 1 7 5 7-5',
  code: 'm7 6-4 4 4 4m6-8 4 4-4 4m-2-10-2 12',
  lock: 'M4 9h12v8H4zm3 0V6a3 3 0 0 1 6 0v3m-3 3v2',
};

export function NavigationIcon({ name }: { name: SiteIcon }) {
  return <svg aria-hidden="true" viewBox="0 0 20 20" width="20" height="20" fill="none" stroke="currentColor"
    strokeWidth="1.45" strokeLinecap="round" strokeLinejoin="round"><path d={strokes[name]} /></svg>;
}

export function DestinationLink({ destination, className, active, onClick, children }: {
  destination: SiteDestination;
  className?: string;
  active?: boolean;
  onClick?: MouseEventHandler<HTMLAnchorElement>;
  children?: ReactNode;
}) {
  return destination.external
    ? <a href={destination.to} className={className} onClick={onClick} aria-label={`${destination.label} (external app)`}>{children}</a>
    : <Link to={destination.to} className={className} onClick={onClick} aria-current={active ? 'page' : undefined}>{children}</Link>;
}

type NavigationProps = { groups: SiteNavigationGroup[]; active?: SiteDestination };

function NavigationLinks({ groups, active, onClick }: NavigationProps & { onClick?: MouseEventHandler<HTMLAnchorElement> }) {
  return groups.map(group =>
    <div className="site-nav__group" key={group.label}>
      <span className="site-nav__label">{group.label}</span>
      {group.links.map(link =>
        <DestinationLink key={link.to} destination={link} active={link === active} className="site-nav__link" onClick={onClick}>
          <NavigationIcon name={link.icon} />
          <span>{link.label}</span>
        </DestinationLink>)}
    </div>);
}

export function SiteNavigation(props: NavigationProps) {
  return <nav className="site-nav" aria-label="Main navigation"><NavigationLinks {...props} /></nav>;
}

export function MobileSiteNavigation(props: NavigationProps) {
  const dialog = useRef<HTMLDialogElement>(null);
  const close = () => dialog.current?.close();
  return <>
    <button type="button" className="site-jump site-menu-trigger" aria-haspopup="dialog" onClick={() => dialog.current?.showModal()}>
      <NavigationIcon name="menu" />Explore
    </button>
    <dialog ref={dialog} className="site-finder" aria-labelledby="site-menu-title">
      <div className="site-finder__bar">
        <h2 id="site-menu-title">Explore UK Mesh</h2>
        <button type="button" className="site-btn site-btn--ghost" onClick={close}>Close</button>
      </div>
      <nav className="site-menu__links" aria-label="Main navigation">
        <NavigationLinks {...props} onClick={event => {
          if (!(event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)) close();
        }} />
      </nav>
    </dialog>
  </>;
}

export function SitePageFinder({ groups }: { groups: SiteNavigationGroup[] }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const input = useRef<HTMLInputElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const [query, setQuery] = useState('');
  const navigate = useNavigate();
  const results = matchingSiteDestinations(groups, query);

  useEffect(() => {
    const handleShortcut = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.key.toLowerCase() !== 'k' || !(event.ctrlKey || event.metaKey) || event.shiftKey || event.altKey
        || (event.target instanceof Element && event.target.closest('input,textarea,select,[contenteditable]'))
        || document.querySelector('dialog[open], [aria-modal="true"]')) return;
      event.preventDefault();
      trigger.current?.click();
    };
    window.addEventListener('keydown', handleShortcut);
    return () => window.removeEventListener('keydown', handleShortcut);
  }, []);

  const open = () => {
    setQuery('');
    if (!dialog.current?.open) dialog.current?.showModal();
    input.current?.focus();
  };
  const close = () => dialog.current?.close();

  return <>
    <button ref={trigger} type="button" className="site-jump" aria-label="Find a page" aria-haspopup="dialog" onClick={open}>
      <NavigationIcon name="search" /><span>Find a page</span>
    </button>
    <dialog ref={dialog} className="site-finder" aria-labelledby="site-finder-title" onKeyDown={event => {
      if (event.key !== 'Escape' || event.nativeEvent.isComposing) return;
      event.preventDefault();
      close();
    }}>
      <div className="site-finder__bar">
        <h2 id="site-finder-title">Find a page</h2>
        <button type="button" className="site-btn site-btn--ghost" onClick={close}>Close</button>
      </div>
      <form className="site-finder__form" onSubmit={event => {
        event.preventDefault();
        const first = results[0]?.links[0];
        if (!first || !query.trim()) return;
        close();
        if (first.external) window.location.assign(first.to);
        else navigate(first.to);
      }}>
        <label className="ui-visually-hidden" htmlFor="site-finder-query">Search pages</label>
        <input ref={input} id="site-finder-query" type="search" value={query} placeholder="Try packets, firmware or forecast"
          onChange={event => setQuery(event.target.value)} />
      </form>
      <div className="site-finder__results">
        {results.length === 0 && <p role="status">No pages match your search.</p>}
        {results.map(group => <section key={group.label}>
          <h3>{group.label}</h3>
          {group.links.map(link => <DestinationLink key={link.to} destination={link} onClick={event => {
            if (!(event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)) close();
          }}>
            <strong>{link.label}</strong><span>{link.description}</span>
          </DestinationLink>)}
        </section>)}
      </div>
    </dialog>
  </>;
}
