import { useEffect, useState } from 'react';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';

export function ToolFrame({ src, title, heading, provider, fullViewUrl = src }: {
  src: string;
  title: string;
  heading: string;
  provider?: string;
  fullViewUrl?: string | false;
}) {
  const [attempt, setAttempt] = useState(0);
  const frameKey = `${src}:${attempt}`;
  const [loadedFrame, setLoadedFrame] = useState('');
  const [slowFrame, setSlowFrame] = useState('');
  const loaded = frameKey === loadedFrame;

  useEffect(() => {
    if (loaded) return;
    const timer = window.setTimeout(() => setSlowFrame(frameKey), 12_000);
    return () => window.clearTimeout(timer);
  }, [frameKey, loaded]);

  return <>
    <SitePageHeader title={heading} subtitle={provider}>
      {(slowFrame === frameKey && !loaded) && <span className="site-header__page-status" role="status">Taking longer to load</span>}
      <button type="button" className="site-btn site-btn--ghost" aria-label="Reload view" title="Reload view"
        onClick={() => setAttempt(value => value + 1)}>
        <NavigationIcon name="reload" />
      </button>
      {fullViewUrl && <a href={fullViewUrl} target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost"
        aria-label="Open full view" title="Open full view">
        <NavigationIcon name="open" />
      </a>}
    </SitePageHeader>
    <iframe key={frameKey} className="site-tool-frame" src={src} title={title} referrerPolicy="no-referrer"
      sandbox="allow-same-origin allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads"
      allow="clipboard-write; geolocation; fullscreen" onLoad={() => setLoadedFrame(frameKey)} />
  </>;
}
