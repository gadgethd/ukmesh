import { SitePageHeader } from './shared/SitePageHeader.js';
import './docs-pages.css';
import './reference.css';
import { useEffect, useLayoutEffect, useRef, useState } from 'react';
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
  const library=title==='Open source';
  const privacy=title==='Privacy';
  const [term,search]=useState('');
  const [category,choose]=useState('');
  const [categories, setCategories] = useState<{name: string; count: number}[]>([]);
  const filterInput = useRef<HTMLInputElement>(null);
  const [total,setTotal]=useState(0);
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
      if (library) {
        const all = fragment.querySelectorAll('.lib-card').length;
        const groups = headings.map(heading => ({
          name: heading.textContent ?? '',
          count: heading.parentElement?.querySelectorAll('.lib-grid .lib-card').length ?? 0,
        })).filter(group => group.count > 0);
        setCategories([{ name: '', count: all }, ...groups]);
        setTotal(all);
      }
      setTopics(headings.map(heading => heading.textContent ?? ''));
      content.current?.replaceChildren(fragment);
      setStatus('ready');
    }).catch(() => { if (!controller.signal.aborted) setStatus('error'); });
    return () => controller.abort();
  }, [url, attempt,library]);
  // Reveal the text and its index together. A late index above the article
  // otherwise shifts everything a reader has already started reading.
  useLayoutEffect(() => {
    if (status !== 'ready' || !location.hash) return;
    const target = document.getElementById(location.hash.slice(1));
    if (target && content.current?.contains(target)) target.scrollIntoView();
  }, [status, url]);
  useLayoutEffect(()=>{
    if(!library||status!=='ready')return;
    let count=0;
    const needle=term.trim().toLowerCase();
    for (const section of content.current?.querySelectorAll<HTMLElement>('.prose-section')??[]){
      const links=section.querySelectorAll<HTMLElement>('.lib-card');
      const matchesCategory=!category||category===section.querySelector('h2')?.textContent;
      let hits=0;
      for(const link of links){
        link.hidden=!matchesCategory||!(link.textContent??'').toLowerCase().includes(needle);
        if(!link.hidden)hits++;
      }
      section.hidden=links.length?hits===0:!!(needle||category);
      count+=hits;
    }
    setTotal(count);
  },[library,status,term,category]);
  const rightsTopic = topics.indexOf('Your rights') + 1;
  return <div className={`site-static-document ${library?'ref-source':privacy?'ref-privacy':''}`} data-loading={status === 'loading' || undefined}>
    <SitePageHeader title={title} subtitle={section} />
    {library&&<>
      <header className="source-heading">
        <div><h2>Inside UK Mesh</h2><p>Projects and data behind UK Mesh. Versions follow this build’s source files.</p></div>
        <a href="https://github.com/gadgethd/ukmesh" target="_blank" rel="noopener noreferrer" className="site-btn site-btn--ghost">Source on GitHub ↗</a>
      </header>
      {status==='ready'&&<div className="ref-filter">
        <label>Search projects<input ref={filterInput} type="search" placeholder="Name or purpose" value={term} onChange={e=>search(e.target.value)}/></label>
        <select aria-label="Project category" value={category} onChange={event => choose(event.target.value)}>
          {categories.map(({ name, count }) =>
            <option key={name} value={name}>{name || 'All categories'} ({count})</option>)}
        </select>
        <div role="group" aria-label="Project category">{categories.map(({ name, count }) =>
          <button type="button" key={name} aria-pressed={category === name} onClick={() => choose(name)}>
            {name || 'All'} <span>{count}</span>
          </button>)}</div>
        <span aria-live="polite">{total} {total===1?'project':'projects'}</span>
      </div>}
      {status==='ready'&&total===0&&<div className="ref-empty"><p>No matching projects.</p>
        <button className="site-btn site-btn--ghost" onClick={() => { search(''); choose(''); filterInput.current?.focus(); }}>Clear filters</button></div>}
    </>}
    {privacy&&<div className="ref-privacy-title"><h2>Privacy at UK Mesh</h2>
      {rightsTopic > 0 && <a href={location.pathname+'#topic-'+rightsTopic}>Your rights ↓</a>}</div>}
    {topics.length > 0 && !library && (
      <nav className="document-topics" aria-label="On this page">
        <strong>On this page</strong>
        {topics.map((topic, i) => <a key={topic} href={`${location.pathname}#topic-${i + 1}`}>{topic}</a>)}
      </nav>
    )}
    <div ref={content} className="document-body" hidden={status !== 'ready'} />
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
