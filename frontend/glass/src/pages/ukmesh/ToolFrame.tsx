import { useEffect, useRef, useState } from 'react';
import { Link } from 'react-router';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';

type Props = {
  src: string;
  title: string;
  heading: string;
  provider?: string;
  fullViewUrl?: string | false;
  feed?: 'chats' | 'packets';
};
type Status = 'loading' | 'slow' | 'unavailable' | 'started';

function companionCheck(provider: string | undefined, feed: Props['feed']) {
  if (provider === 'CoreScope') return {
    root: '#app', control: '#liveMap.leaflet-container .leaflet-control-zoom a',
    alternative: '/repeater', name: 'Find a repeater',
  };
  if (feed === 'packets') return {
    root: '#root', control: '[role=toolbar] button',
    alternative: '/stats', name: 'Network statistics',
  };
  if (feed === 'chats') return {
    root: '#root', control: '.ukmesh-feed-panel input',
    alternative: '/companion', name: 'Channel activity',
  };
  return null;
}

function visible(element: Element) {
  if (element.closest('[hidden], [inert], [aria-hidden="true"], [aria-disabled="true"], :disabled')) return false;
  const bounds = element.getBoundingClientRect();
  return bounds.width > 0 && bounds.height > 0 &&
    (element.checkVisibility?.({ visibilityProperty: true }) ?? true);
}

// An iframe's load event also fires for an HTTP error document. Check only
// that the same-origin companion mounted its controls. A feed can be empty.
// Stop observing after startup, even if optional background resources fail.
export function ToolFrame(props: Props) {
  return <Frame key={props.src} {...props}/>;
}

function Frame({src, heading, title, provider, fullViewUrl = src, feed}: Props) {
  const [attempt, setAttempt] = useState(0);
  const [status, setStatus] = useState<Status>('loading');
  const frame = useRef<HTMLIFrameElement>(null);
  const check = companionCheck(provider, feed);

  useEffect(() => {
    const current = frame.current;
    if (!current) return;
    const expected = companionCheck(provider, feed);
    let disconnect: (() => void) | undefined;
    let pending = true;
    const timeout = window.setTimeout(() => {
      if (pending) setStatus('slow');
    }, 12_000);

    function stop() {
      window.clearTimeout(timeout);
      disconnect?.();
      pending = false;
    }

    function loaded() {
      if (!current || !pending) return;
      const doc = current.contentDocument;
      if (doc?.URL === 'about:blank') return;
      if (!expected) {
        setStatus('started');
        stop();
        return;
      }
      // A replaced document can no longer fire useful mutation events.
      disconnect?.();
      const root = doc?.querySelector(expected.root);
      if (!root) {
        setStatus('unavailable');
        stop();
        return;
      }
      const inspect = () => {
        if (![...root.querySelectorAll(expected.control)].some(visible)) return;
        if (provider === 'CoreScope' && ![...root.querySelectorAll<HTMLImageElement>(
          '#liveMap .leaflet-tile-pane img.leaflet-tile-loaded'
        )].some(tile => tile.complete && tile.naturalWidth > 0 && visible(tile))) return;
        setStatus('started');
        stop();
      };
      const observer = new MutationObserver(inspect);
      observer.observe(root, {subtree:true, childList:true, attributes:true,
        attributeFilter:['class','role','hidden','aria-hidden','disabled','aria-disabled']});
      root.addEventListener('load', inspect, true);
      disconnect = () => {
        observer.disconnect();
        root.removeEventListener('load', inspect, true);
      };
      inspect();
    }

    current.addEventListener('load', loaded);
    if (current.contentDocument?.readyState === 'complete') loaded();
    return () => {
      stop();
      current.removeEventListener('load', loaded);
    };
  }, [src, provider, feed, attempt]);

  const retry = () => {
    setStatus('loading');
    setAttempt(value => value + 1);
  };
  const failed = status === 'unavailable';
  return <>
    <SitePageHeader title={heading} subtitle={provider}>
      {!check && status === 'slow' && <span className="site-header__page-status" role="status">Taking longer to load</span>}
      <button type="button" className="site-btn site-btn--ghost" aria-label="Reload view" title="Reload view" onClick={retry}>
        <NavigationIcon name="reload"/>
      </button>
      {fullViewUrl && <a href={fullViewUrl} target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost"
        aria-label="Open full view" title="Open full view">
        <NavigationIcon name="open"/>
      </a>}
    </SitePageHeader>
    {check && (failed || status === 'slow') && <div className="tool-recovery">
      <p role="status">{heading} {failed ? 'could not load.' : 'is taking longer to load.'}</p>
      <button type="button" className="site-btn site-btn--ghost" onClick={retry}>Try again</button>
      <Link to={check.alternative}>{check.name} →</Link>
    </div>}
    {!failed && <iframe key={attempt} ref={frame} className="site-tool-frame" src={src} title={title}
      referrerPolicy="no-referrer" data-tool-state={status}
      sandbox="allow-same-origin allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads"
      allow="clipboard-write; geolocation; fullscreen"/>}
  </>;
}
