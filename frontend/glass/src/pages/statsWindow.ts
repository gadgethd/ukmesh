import type { ChartData } from '../components/stats/StatsPrimitives.js';
import type { PublicScope } from '../utils/scope.js';
import archive from './ukmesh/network-hourly.json';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
export const archivedTraffic = {
  rows: archive,
  total: archive.reduce((sum, row) => sum + row.count, 0),
  end: Date.parse(archive[archive.length - 1].hour) + HOUR,
  label: '6–7 Dec 2026 · 06:00–06:00 UTC',
};

export type OverviewData = Pick<ChartData, 'packetsPerHour'> & {
  snapshot: ChartData['snapshot'] & { scope: string; scopeKind: 'network'; windowEnd?: string };
  summary: Pick<ChartData['summary'], 'totalPackets24h' | 'uniqueRadios24h'>;
};

export function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

export function cutoff(data: OverviewData) {
  // Archived v4 responses only have a generation timestamp.
  return Date.parse(data.snapshot.windowEnd ?? data.snapshot.generatedAt);
}

export function matchesNetwork(value: unknown, scope: PublicScope) {
  const snapshot = (value as OverviewData | null)?.snapshot;
  return snapshot?.scopeKind === 'network' && snapshot.scope === scope.network
    && snapshot.visibilityGeneration === scope.privacyGeneration;
}

export function isOverview(value: unknown, scope: PublicScope): value is OverviewData {
  if (!matchesNetwork(value, scope)) return false;
  const data = value as OverviewData;
  const { snapshot, summary, packetsPerHour: rows } = data;
  const end = cutoff(data);
  const published = Date.parse(snapshot.generatedAt);
  if (snapshot.status !== 'complete' || typeof snapshot.generatedAt !== 'string' || !Number.isFinite(published)
    || (snapshot.windowEnd !== undefined && typeof snapshot.windowEnd !== 'string')
    || !Number.isFinite(end) || end > published || !isCount(summary?.totalPackets24h) || !isCount(summary.uniqueRadios24h)
    || !Array.isArray(rows) || !rows.length || rows.length > 25) return false;
  // A rolling 24 h interval normally intersects 25 UTC buckets. On the exact
  // hour, the end bucket is outside the window. Never fill missing hours with 0.
  const first = Math.floor(end / HOUR) - 24;
  if (rows.length !== Math.ceil(end / HOUR) - first) return false;
  return rows.every((row, i) => isCount(row?.count) && typeof row.hour === 'string' && Date.parse(row.hour) === (first + i) * HOUR)
    && rows.reduce((sum, row) => sum + row.count, 0) === summary.totalPackets24h;
}

const dateFormat = new Intl.DateTimeFormat('en-GB', { day:'numeric', month:'short', timeZone:'UTC' });
const clockFormat = new Intl.DateTimeFormat('en-GB', { hour:'2-digit', minute:'2-digit', timeZone:'UTC' });
export const utcDay = (value: number) => dateFormat.format(value);
export const utcClock = (value: number) => clockFormat.format(value);
export const shortStamp = (value: number) => utcDay(value) + ' · ' + utcClock(value) + ' UTC';

// All buckets are clipped to the same half-open interval as the server. At
// midnight include both dates, even when the end is the next calendar year.
export function utcInterval(from: number, to: number) {
  const crossDay = Math.floor(from / DAY) !== Math.floor(to / DAY);
  const clock = (at: number) => {
    if (to - from >= 60_000) return utcClock(at);
    const iso = new Date(at).toISOString();
    return iso.slice(11, to - from < 1000 ? 23 : 19);
  };
  const endDate = crossDay ? utcDay(to) + ' · ' : '';
  return utcDay(from) + ' · ' + clock(from) + '–' + endDate + clock(to) + ' UTC';
}

export function hourLabel(hour: string, end: number) {
  const bucket = Date.parse(hour);
  const from = Math.max(end - DAY, bucket);
  const to = Math.min(end, bucket + HOUR);
  return utcInterval(from, to) + (to - from < HOUR ? ' · Partial' : '');
}

export function dayLabel(day: string, end: number) {
  const bucket = Date.parse(day);
  const from = Math.max(end - 7 * DAY, bucket);
  const to = Math.min(end, bucket + DAY);
  return utcInterval(from, to) + (to - from < DAY ? ' · Partial' : '');
}
