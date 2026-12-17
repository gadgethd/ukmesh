import test from 'node:test';
import assert from 'node:assert/strict';
import type { PublicIncident } from '../features/spam/payload.js';
import { filterReports, reportSnapshot, type Reports } from './incidentSnapshot.js';

const now = '2026-12-10T13:00:00Z';
function incident(id: string, confidence: number, lastSeen = now): PublicIncident {
  return {
    id, confidence, lastSeen, firstSeen: lastSeen, status: 'active', network: 'test', messageCount: 4,
    observerCount: 2, channels: [], similarUsernames: [], reasons: [], usernameVariants: 2,
    sampleMessage: '', spamMarker: false,
    origin: { confidence, level: 'insufficient', observerCount: 2, region: '', zone: null, reasons: [] },
  };
}
function reports(incidents: PublicIncident[], totalIncidents = incidents.length): Reports {
  return { incidents, status: {
    totalIncidents, updatedAt: now, activeIncidents: totalIncidents, ongoing: totalIncidents > 0,
    messagesLast24h: totalIncidents * 4, observersInvolved: 2 * totalIncidents,
    lastIncidentAt: incidents[0]?.lastSeen ?? null,
  } };
}

test('one complete snapshot serves both confidence levels, including the 50% boundary', async () => {
  const all = reports([incident('a', .49), incident('b', .5, '2026-12-10T10:00:00Z'),
    { ...incident('c', .72, '2026-12-09T13:00:00Z'), status: 'closed' }]);
  const reads: number[] = [];
  const snapshot = await reportSnapshot(new AbortController().signal, async (_, threshold) => {
    reads.push(threshold);
    return all;
  });
  assert.equal(snapshot.all, all);
  assert.deepEqual(snapshot.standard.incidents.map(i => i.id), ['b', 'c']);
  assert.deepEqual(snapshot.standard.status, {
    updatedAt: now, activeIncidents: 1, ongoing: true, totalIncidents: 2, messagesLast24h: 4,
    observersInvolved: 2, lastIncidentAt: '2026-12-10T10:00:00Z',
  });
  assert.deepEqual(reads, [0]);
  assert.deepEqual(filterReports(reports([incident('d', 0)])), reports([]));
});

test('partial and capped reports use a second server snapshot for accurate totals', async () => {
  for (const all of [reports([], 3), reports(Array.from({ length: 200 }, (_, i) => incident(String(i), .2)))]) {
    const standard = reports([incident('one', .7)], 2);
    const reads: number[] = [];
    const result = await reportSnapshot(new AbortController().signal, async (_, threshold) => {
      reads.push(threshold);
      return threshold ? standard : all;
    });
    assert.deepEqual(reads, [0, .5]);
    assert.deepEqual(result, { all, standard });
  }
});

test('a scope change aborts the fallback read and a failed request is never retried automatically', async () => {
  const controller = new AbortController();
  const reads: number[] = [];
  await assert.rejects(reportSnapshot(controller.signal, async (_, threshold) => {
    reads.push(threshold);
    controller.abort();
    return reports([], 1);
  }), { name: 'AbortError' });
  await assert.rejects(reportSnapshot(new AbortController().signal, async (_, threshold) => {
    reads.push(threshold);
    throw Error('Rate limited');
  }), /Rate limited/);
  assert.deepEqual(reads, [0, 0]);
});
