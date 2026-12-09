import { useState } from 'react';
import { useWatchlist, type WatchEntry } from '../../hooks/useWatchlist.js';
import { getCurrentSite } from '../../config/site.js';

export function watchEntryHref(entry: WatchEntry): string {
  const site = getCurrentSite();
  const target = entry.category === 'node' || entry.category === 'search'
    ? new URL(site.appUrl)
    : new URL(site.appHomeUrl);
  if (entry.category === 'node') target.searchParams.set('node', entry.id);
  if (entry.category === 'search') target.searchParams.set('search', entry.id);
  if (entry.category === 'region' || entry.category === 'observer') {
    target.pathname = '/feed/packets';
    target.searchParams.set('region', entry.id);
  }
  if (entry.category === 'packet_type') {
    target.pathname = '/feed/packets';
    target.searchParams.set('type', entry.id);
  }
  if (entry.category === 'spam_incident') {
    target.pathname = '/spam';
    target.searchParams.set('incident', entry.id);
  }
  return target.toString();
}

export function WatchlistPanel({ collapsible = true }: { collapsible?: boolean }) {
  const { entries, remove } = useWatchlist();
  const [open, setOpen] = useState(() => {
    try {
      return localStorage.getItem('meshcore-watchlist-collapsed-v1') !== '1';
    } catch { return true; }
  });
  const list = entries.length === 0 ? <p>Star nodes, searches, regions, packet types, or spam incidents to keep them here.</p> : (
    <ul>{entries.map((entry) => (
      <li key={`${entry.category}:${entry.id}`}>
        <a href={watchEntryHref(entry)}>
          <small>{entry.category.replace(/_/g, ' ')} · {entry.scope}</small>
          {entry.label}
        </a>
        <button type="button" onClick={() => remove(entry.category, entry.id, entry.scope)} aria-label={`Remove ${entry.label} from watchlist`}>×</button>
      </li>
    ))}</ul>
  );

  if (!collapsible) return <div className="watchlist-panel watchlist-panel--expanded">{list}</div>;

  return (
    <details
      className="watchlist-panel"
      open={open}
      onToggle={(event) => {
        const next = event.currentTarget.open;
        setOpen(next);
        try { localStorage.setItem('meshcore-watchlist-collapsed-v1', next ? '0' : '1'); }
        catch { /* persistence is best-effort */ }
      }}
    >
      <summary>Watchlist <span>{entries.length}</span></summary>
      {list}
    </details>
  );
}
