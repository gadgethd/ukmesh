import { createHash } from 'node:crypto';
import type { SpamMessageConfig } from './config.js';
import type { Incident, MessageRecord } from './types.js';

export const ENCRYPTED_CHANNEL = 'Unknown channel (encrypted)';

// A channel byte can collide. Require repeated complete tails in a dense
// window to start an incident. Exact matches can then continue at a slower rate.
export function encryptedIncidents(records: MessageRecord[], cfg: SpamMessageConfig): Incident[] {
  const groups = new Map<string, Map<string, MessageRecord>>();
  for (const record of records) {
    if (!record.encryptedPattern || !record.channelHash) continue;
    const key = record.network + ':' + record.channelHash;
    const group = groups.get(key) ?? new Map<string, MessageRecord>();
    group.set(record.id, record);
    groups.set(key, group);
  }

  const incidents: Incident[] = [];
  for (const group of groups.values()) {
    const rows = [...group.values()].sort((a, b) => a.observedAt - b.observedAt);
    const evidence = new Set<MessageRecord>();
    // Two sliding windows cover a single looping message and a rotating
    // set of templates. Keep unreported matches pending until a burst qualifies.
    for (const [windowMs, minimum] of [
      [cfg.burstWindowMs, Math.max(8, cfg.minTransmissions, cfg.minBurst)],
      [cfg.joinWindowMs, Math.max(25, cfg.floodMinMessages, cfg.minTransmissions)],
    ] as const) {
      const counts = new Map<string, number>();
      const pending = new Map<string, Set<MessageRecord>>();
      const ready = new Set<string>();
      let start = 0;
      let repeated = 0;
      function change(row: MessageRecord, delta: number) {
        const pattern = row.encryptedPattern!;
        const waiting = pending.get(pattern) ?? new Set<MessageRecord>();
        if (delta > 0) waiting.add(row);
        else waiting.delete(row);
        pending.set(pattern, waiting);
        const n = counts.get(pattern) ?? 0;
        counts.set(pattern, n + delta);
        if (n + delta >= 3 && waiting.size) ready.add(pattern);
        else ready.delete(pattern);
        repeated += (n + delta >= 3 ? n + delta : 0) - (n >= 3 ? n : 0);
      }
      for (const row of rows) {
        change(row, 1);
        while (row.observedAt - rows[start]!.observedAt > Math.max(0, windowMs)) {
          change(rows[start++]!, -1);
        }
        if (repeated < minimum) continue;
        for (const pattern of ready) {
          const waiting = pending.get(pattern)!;
          for (const candidate of waiting) evidence.add(candidate);
          waiting.clear();
        }
        ready.clear();
      }
    }
    const burst = rows.filter(row => evidence.has(row));
    const first = burst[0];
    const patterns = new Set(burst.map(row => row.encryptedPattern));
    const burstObservers = new Set(burst.flatMap(m => m.observers.map(o => o.observerId)));
    const burstKey = first && burstObservers.size >= 2
      ? burst.find(m => m.priorCampaign)?.priorCampaign?.key ?? createHash('sha256').update(JSON.stringify([
          'encrypted', first.network, first.channelHash, first.encryptedPattern,
        ])).digest('hex').slice(0, 16)
      : undefined;

    // Only exact tails from a qualified burst can advance lastSeen. Keep the
    // same incident ID even after that burst falls out of the rolling window.
    const campaigns = new Map<string, MessageRecord[]>();
    for (const row of rows) {
      const key = row.priorCampaign?.key ?? (first && row.observedAt >= first.observedAt
        && patterns.has(row.encryptedPattern) ? burstKey : undefined);
      if (!key) continue;
      const members = campaigns.get(key) ?? [];
      members.push(row);
      campaigns.set(key, members);
    }
    for (let [key, members] of campaigns) {
      const lastMember = members.at(-1)!;
      const lastSeen = lastMember.observedAt;
      const prior = members.find(m => m.priorCampaign)?.priorCampaign;
      // Leave the existing snapshot intact when only old evidence remains.
      if (prior && lastSeen <= prior.lastSeen && key !== burstKey) continue;
      const observers = new Set(members.flatMap(m => m.observers.map(o => o.observerId)));
      const reasons = ['Repeated encrypted blocks in a burst'];
      const matches = members.flatMap(m => m.publicMatch ? [m.publicMatch] : []);
      const channel = matches.length >= Math.max(3, members.length * 0.8)
        && new Set(matches.map(m => m.channel)).size === 1 ? matches[0]?.channel : undefined;
      let representativeText = 'Encrypted messages · content unavailable';
      if (channel) {
        reasons.push(`${matches.length} of ${members.length} transmissions verified on this public channel`);
        const repeats = new Map<string, { sample: string; count: number }>();
        for (const { digest, sample } of matches) {
          repeats.set(digest, { sample, count: (repeats.get(digest)?.count ?? 0) + 1 });
        }
        const repeated = [...repeats.values()].filter(r => r.count >= 3)
          .sort((a, b) => Number(a.sample.includes('[redacted]')) - Number(b.sample.includes('[redacted]'))
            || b.count - a.count);
        representativeText = repeated[0]?.sample ?? 'No repeated message sample available';
        members = members.map(m => m.publicMatch ? { ...m, channelLabel: channel } : m);
      } else {
        reasons.push('Contents and sender identities unknown');
      }
      if (!evidence.has(lastMember)) reasons.push('Later transmissions match the encrypted pattern');
      incidents.push({
        key, network: members[0]!.network, members, firstSeen: members[0]!.observedAt,
        lastSeen, messageCount: members.length,
        observerCount: observers.size, channels: [channel ?? ENCRYPTED_CHANNEL], senderNames: [],
        representativeText, canonicalText: '',
        hasSpamMarker: false, hasUrl: false, score: members.length >= 25 ? 0.75 : 0.6, reasons,
      });
    }
  }
  return incidents;
}
