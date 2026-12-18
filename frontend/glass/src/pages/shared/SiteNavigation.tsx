import { useLayoutEffect, useEffect, useRef, useState, type MouseEventHandler, type ReactNode } from 'react';
import { Link, useNavigate } from 'react-router';
import {
  matchingSiteDestinations, type SiteDestination, type SiteIcon, type SiteNavigationGroup,
} from '../../config/siteNavigation.js';

export function NavigationIcon({ name }: { name: SiteIcon }) {
  return <svg aria-hidden="true" viewBox="0 0 20 20" width="20" height="20" fill="none" stroke="currentColor"
    strokeWidth="1.45" strokeLinecap="round" strokeLinejoin="round"><use href={`#ukmesh-nav-${name}`} /></svg>;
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

function MotionControl(){
  const [paused,setPaused]=useState(()=>document.documentElement.hasAttribute('data-motion-paused'));
  useEffect(()=>{
    const sync=()=>setPaused(document.documentElement.hasAttribute('data-motion-paused'));
    window.addEventListener('ukmesh-motion',sync);
    return ()=>window.removeEventListener('ukmesh-motion',sync);
  },[]);

  return <button type="button" className="motion-control" onClick={()=>{
    document.documentElement.toggleAttribute('data-motion-paused',!paused);
    window.dispatchEvent(new Event("ukmesh-motion"));
    try{localStorage.setItem('ukmesh-teal-paused',String(!paused))}catch{ /* Preference is optional. */ }
  }}><svg aria-hidden="true" width="16" height="16" viewBox="0 0 16 16" fill="currentColor">
    <path d={paused?'M4 2l9 6-9 6z':'M4 3h3v10H4zM9 3h3v10H9z'}/>
  </svg>{paused?'Resume motion':'Pause motion'}</button>
}
function NavigationLinks({ groups, active, onClick }: NavigationProps & { onClick?: MouseEventHandler<HTMLAnchorElement> }) {
  return groups.map(group =>
    <div className="site-nav__group" key={group.label}>
      <span className="site-nav__label">{group.label}</span>
      {group.links.map(link =>
        <DestinationLink key={link.to} destination={link} active={link === active} className="site-nav__link" onClick={onClick}>
          <NavigationIcon name={link.icon} />
          <span>{link.label}</span>{link.external&&<span className="outbound" aria-hidden="true">↗</span>}
        </DestinationLink>)}
    </div>);
}

export function SiteNavigation(props: NavigationProps) {
  const nav=useRef<HTMLElement>(null);
  const last=useRef<number|undefined>(undefined);
  useLayoutEffect(()=>{
    const active=nav.current?.querySelector<HTMLElement>('[aria-current="page"]');
    if(!active||!active.offsetHeight){last.current=undefined;return}
    const previous=last.current;
    last.current=active.offsetTop;
    if(previous===undefined||previous===last.current||document.documentElement.hasAttribute('data-motion-paused')||
      window.matchMedia('(prefers-reduced-motion:reduce)').matches)return;
    const distance=previous-last.current;
    const near=Math.abs(distance)<active.offsetHeight*4;
    try {
      const transition=active.animate([
        {transform:'translateY('+(near?distance:Math.sign(distance)*10)+'px) scale('+ (near?'.94,1.06':'.94,.92') +')',opacity:near?.86:.25},
        {transform:'translateY(0) scale(1)',opacity:1}
      ],{pseudoElement:'::before',duration:near?265:185,easing:'cubic-bezier(.2,.85,.2,1)'});
      return ()=>transition.cancel();
    }catch{ /* The selected link remains visible without animated pseudo-elements. */ }
  },[props.active]);
  return <nav ref={nav} className="site-nav"  aria-label="Main navigation"><NavigationLinks {...props} /><MotionControl/></nav>;
}

export function MobileSiteNavigation(props: NavigationProps) {
  const dialog = useRef<HTMLDialogElement>(null);
  const close = () => dialog.current?.close();
  return <>
    <button type="button" className="site-jump site-menu-trigger" aria-label="Explore" aria-haspopup="dialog" onClick={() => dialog.current?.showModal()}>
      <NavigationIcon name="menu" /><span>Explore</span>
    </button>
    <dialog ref={dialog} className="site-finder" aria-labelledby="site-menu-title">
      <div className="site-finder__bar">
        <h2 id="site-menu-title">UK Mesh</h2>
        <button type="button" className="site-btn site-btn--ghost" onClick={close}>Close</button>
      </div>
      <nav className="site-menu__links" aria-label="Main navigation">
        <NavigationLinks {...props} onClick={event => {
          if (!(event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)) close();
        }} />
        <MotionControl/>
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
            <NavigationIcon name={link.icon}/><strong>{link.label}</strong><span>{link.description}</span>
          </DestinationLink>)}
        </section>)}
      </div>
    </dialog>
  </>;
}
