import { useEffect, useState } from 'react';
import { createPortal } from 'react-dom';
import { useOutletContext } from 'react-router';
import { NavigationIcon } from '../shared/SiteNavigation.js';

export function ToolFrame({ src, title, heading, provider, fullViewUrl = src }: {
  src: string;
  title: string;
  heading: string;
  provider?: string;
  fullViewUrl?: string | false;
}) {
  const toolSlot = useOutletContext<HTMLDivElement | null>();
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

  return <section className="site-tool-workspace" aria-label={title}>
    {toolSlot && createPortal(<>
      <div className="site-header__tool-name">
        <h1>{heading}</h1>
        {provider && <span>{provider}</span>}
      </div>
      <div className="site-header__tool-actions">
        {(slowFrame === frameKey && !loaded) && <span className="site-header__tool-status" role="status">Taking longer to load</span>}
        <button type="button" className="site-btn site-btn--ghost" aria-label="Reload view" title="Reload view"
          onClick={() => setAttempt(value => value + 1)}>
          <NavigationIcon name="reload" /><span>Reload view</span>
        </button>
        {fullViewUrl && <a href={fullViewUrl} target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost"
          aria-label="Open full view" title="Open full view">
          <NavigationIcon name="open" /><span>Open full view</span>
        </a>}
      </div>
    </>, toolSlot)}
    <iframe key={frameKey} className="site-tool-frame" src={src} title={title} referrerPolicy="no-referrer"
      sandbox="allow-same-origin allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads"
      allow="clipboard-write; geolocation; fullscreen" onLoad={() => setLoadedFrame(frameKey)} />
  </section>;
}
