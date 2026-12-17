import { useEffect, useRef, useState } from 'react';
import { useLocation, useNavigate } from 'react-router';
import { StaticDocument } from '../StaticDocument.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import url from '../content/docs.html?url';
import '../radio-journey.css';

export function UKBestPracticePage() {
  const guide = useRef<HTMLDivElement>(null);
  const pendingFocus = useRef<HTMLElement | null>(null);
  const [query, setQuery] = useState('');
  const { hash, key } = useLocation();
  const navigate = useNavigate();
  const selected = /^#topic-[1-4]$/.test(hash) ? hash.slice(-1) : '1';
  const term = query.trim().toLowerCase();
  const topics = guide.current?.querySelectorAll<HTMLElement>('.document-body h2') ?? [];
  const matches = term ? Array.from(topics).filter(topic =>
    topic.closest('section')?.textContent?.toLowerCase().includes(term)) : [];

  useEffect(() => {
    // StaticDocument creates its headings and navigation after the article loads.
    const root = guide.current!;
    const sync = () => {
      const links = root.querySelectorAll<HTMLAnchorElement>('.document-topics a');
      links.forEach(link => {
        if (link.hash === '#topic-' + selected) link.setAttribute('aria-current', 'location');
        else link.removeAttribute('aria-current');
      });
      return links.length > 0;
    };
    if (sync()) return;
    const observer = new MutationObserver(() => { if (sync()) observer.disconnect(); });
    observer.observe(root, {childList:true, subtree:true});
    return () => observer.disconnect();
  }, [selected]);

  useEffect(() => {
    const heading = pendingFocus.current;
    if (!heading || heading.id !== 'topic-' + selected) return;
    pendingFocus.current = null;
    heading.focus({preventScroll:true});
    if (window.scrollY > 80) window.scrollTo(0,0);
  }, [key, selected]);

  function jump(topic: HTMLElement) {
    setQuery('');
    pendingFocus.current = topic;
    navigate({hash: '#' + topic.id});
  }
  return <div className="radio-guides" data-topic={selected} ref={guide} onClick={event => {
    const anchor = (event.target as Element).closest<HTMLAnchorElement>('.document-topics a');
    if (!anchor || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    const topic = document.getElementById(anchor.hash.slice(1));
    if (topic) { event.preventDefault(); jump(topic); }
  }}>
    <header>
      <h2>Radio guides</h2>
      <form role="search" onSubmit={event => { event.preventDefault(); if (matches[0]) jump(matches[0]); }}>
        <label><NavigationIcon name="search"/>
          <input value={query} onChange={event => setQuery(event.target.value)} type="search" aria-label="Search radio guides" placeholder="Search radio guides"/>
        </label>
      </form>
      {term && <div className="guide-results">
        <span role="status">{matches.length ? matches.length + (matches.length === 1 ? ' guide' : ' guides') : 'No guides match that search.'}</span>
        {matches.map(topic => <button type="button" key={topic.id} onClick={() => jump(topic)}>{topic.textContent}</button>)}
      </div>}
    </header>
    <StaticDocument url={url} title="Radio guides" section="Radio setup" />
  </div>;
}
