import { useEffect, useState } from 'react';

export function ToolFrame({ src, title, heading, provider, fullViewUrl = src }: {
  src: string;
  title: string;
  heading?: string;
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

  return <section className="site-tool-workspace" aria-label={title}>
    <header className="site-tool-workspace__bar">
      <div className="site-tool-workspace__name">
        {heading ? <h1>{heading}</h1> : <strong>{title}</strong>}
        {provider && <span className="site-tool-workspace__source">{provider}</span>}
      </div>
      <div className="site-tool-workspace__actions">
        {(slowFrame === frameKey && !loaded) && <span role="status">Taking longer to load</span>}
        <button type="button" className="site-btn site-btn--ghost" onClick={() => setAttempt(value => value + 1)}>Reload view</button>
        {fullViewUrl && <a href={fullViewUrl} target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost">Open full view <span aria-hidden="true">↗</span></a>}
      </div>
    </header>
    <iframe key={frameKey} className="site-tool-frame" src={src} title={title} referrerPolicy="no-referrer"
      sandbox="allow-same-origin allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads"
      allow="clipboard-write; geolocation; fullscreen" onLoad={() => setLoadedFrame(frameKey)} />
  </section>;
}
