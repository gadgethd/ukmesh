import type { PublicIncident, StatusResp } from '../features/spam/payload.js';
import { isIncidentsResp, isStatusResp } from '../features/spam/payload.js';
import { fetchJson } from '../utils/api.js';

export type Reports = { status: StatusResp; incidents: PublicIncident[] };
export type ReportSnapshot = { all: Reports; standard: Reports };
const limit = 200;
const threshold = 0.5;

export function filterReports(all: Reports): Reports {
  const incidents = all.incidents.filter(row => row.confidence >= threshold);
  if (incidents.length === all.incidents.length) return all;
  const recent = Date.parse(all.status.updatedAt) - 86_400_000;
  const active = incidents.filter(row => row.status === 'active');
  let lastIncidentAt: string | null = null;
  let messagesLast24h = 0;
  for (const row of incidents) {
    if (!lastIncidentAt || Date.parse(row.lastSeen) > Date.parse(lastIncidentAt)) lastIncidentAt = row.lastSeen;
    if (Date.parse(row.lastSeen) > recent) messagesLast24h += row.messageCount;
  }
  return {
    incidents, status: {
      updatedAt: all.status.updatedAt, ongoing: active.length > 0, activeIncidents: active.length,
      totalIncidents: incidents.length, messagesLast24h, lastIncidentAt,
      observersInvolved: active.reduce((n, row) => n + row.observerCount, 0),
    },
  };
}

async function fetchReports(signal: AbortSignal, confidence: number): Promise<Reports> {
  const request = { cache: 'no-store', signal } as const;
  const [status, list] = await Promise.all([
    fetchJson('/api/spam/messages/status?minConfidence=' + confidence, request,
      { maxBytes: 128 * 1024, validate: isStatusResp }),
    fetchJson('/api/spam/messages/incidents?limit=' + limit + '&minConfidence=' + confidence, request,
      { maxBytes: 4 * 1024 * 1024, validate: isIncidentsResp }),
  ]);
  return { status, incidents: list.incidents };
}

export async function reportSnapshot(signal: AbortSignal, read = fetchReports): Promise<ReportSnapshot> {
  const all = await read(signal, 0);
  // A capped or privacy-filtered page cannot provide totals for a different
  // threshold. Ask the server once for that view, never on a checkbox click.
  const complete = all.incidents.length === all.status.totalIncidents && all.incidents.length < limit;
  signal.throwIfAborted();
  const standard = complete ? filterReports(all) : await read(signal, threshold);
  return { all, standard };
}
