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
  radio: 'M3 10a7 7 0 0 1 14 0M6 10a4 4 0 0 1 8 0m-4 1v6m-3 0h6',
  search: 'M13 13l4 4M14 9A5 5 0 1 1 4 9a5 5 0 0 1 10 0Z',
  owner: 'M13 6a3 3 0 1 1-6 0 3 3 0 0 1 6 0ZM4 17v-1a6 6 0 0 1 12 0v1Z',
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
          {link.icon && <NavigationIcon name={link.icon} />}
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
