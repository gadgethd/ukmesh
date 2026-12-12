import { SitePageHeader } from './shared/SitePageHeader.js';
import './docs-pages.css';
import { useEffect, useRef, useState } from 'react';
import { boundedResponseText } from '../utils/api.js';

const tags = new Set('A BR CODE DIV EM H1 H2 H3 LI OL P PRE SECTION SPAN STRONG UL'.split(' '));
const attributes = new Set(['aria-label', 'class', 'tabindex', 'href', 'target', 'rel']);

async function loadDocument(url: string, signal: AbortSignal) {
  const response = await fetch(url, { redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(8_000)]) });
  if (!response.ok) throw new Error('Document unavailable');
  const document = new DOMParser().parseFromString(await boundedResponseText(response, 64 * 1024), 'text/html');
  const template = document.querySelector<HTMLTemplateElement>('template#ukmesh-document');
  if (!template) throw new Error('Document malformed');
  for (const node of template.content.querySelectorAll('*')) {
    if (!tags.has(node.tagName) || node.getAttributeNames().some(name => !attributes.has(name))) throw new Error('Invalid document markup');
    const href = node.getAttribute('href');
    if (href && !['https:', 'http:', 'mailto:'].includes(new URL(href, location.origin).protocol)) {
      throw new Error('Invalid document link');
    }
  }
  return template.content;
}

export function StaticDocument({ url, title, section }: { url: string; title: string; section: string }) {
  const content = useRef<HTMLDivElement>(null);
  const [topics, setTopics] = useState<string[]>([]);
  const [attempt, setAttempt] = useState(0);
  const [status, setStatus] = useState<'loading' | 'ready' | 'error'>('loading');
  useEffect(() => {
    const controller = new AbortController();
    void loadDocument(url, controller.signal).then(fragment => {
      if (controller.signal.aborted) return;
      const headings = Array.from(fragment.querySelectorAll('h2'));
      headings.forEach((heading, i) => {
        heading.id = `topic-${i + 1}`;
        heading.tabIndex = -1;
      });
      setTopics(headings.map(heading => heading.textContent ?? ''));
      content.current?.replaceChildren(fragment);
      headings.find(heading => '#' + heading.id === location.hash)?.scrollIntoView();
      setStatus('ready');
    }).catch(() => { if (!controller.signal.aborted) setStatus('error'); });
    return () => controller.abort();
  }, [url, attempt]);
  return <div className="site-static-document" data-loading={status === 'loading' || undefined}>
    <SitePageHeader title={title} subtitle={section} />
    {topics.length > 0 && (
      <nav className="document-topics" aria-label="On this page">
        <strong>On this page</strong>
        {topics.map((topic, i) => <a key={topic} href={`#topic-${i + 1}`}>{topic}</a>)}
      </nav>
    )}
    <div ref={content} className="document-body" />
    {status === 'loading' && <p className="site-content site-page-summary" role="status">Loading documentation…</p>}
    {status === 'error' && <div className="site-content">
      <p role="status">Could not load this page.</p>
      <button type="button" className="site-btn site-btn--ghost" onClick={() => {
        setStatus('loading');
        setAttempt(value => value + 1);
      }}>Try again</button>
    </div>}
  </div>;
}
