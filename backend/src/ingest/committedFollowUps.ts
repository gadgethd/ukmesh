import { normalizeHistoricPathPrefix, reactivateHistoricPathNodeBatch } from '../repositories/pathEvidence.js';
import { postPersistDroppedTotal, postPersistInFlightGauge } from '../metrics/ingest.js';
import { makePathObservation, type PathObservation } from '../path-beta/observation.js';
import type { DatabaseQueryFn } from '../db/contracts.js';
import type { IngestEvents } from './events.js';

const RELAY_HINT_BATCH_MS = 100;
const MAX_RETAINED_PREFIXES = 1_024;

export type PostPersistFollowUpArgs = {
  finalHash: string;
  decodedPathHashSizeBytes: number | undefined;
  path: string[] | undefined;
  decodedRouteType: number | undefined;
  network: string;
  resolvedPacketType: number | undefined;
};

export function createCommittedFollowUps({ query, observePath, emitNodeUpsert }: {
  query: DatabaseQueryFn;
  observePath?: (observation: PathObservation) => void;
  emitNodeUpsert: IngestEvents['emitNodeUpsert'];
}) {
  let active: Promise<void> | undefined;
  type Hint = { hashes: Map<string, number>; sizeBytes: 2 | 3; network: string };
  const pending = new Map<string, Hint>();
  let timer: NodeJS.Timeout | undefined;
  let retainedPrefixes = 0;
  let closed = false;

  // Historic hints share the ingest connection pool with packet writes.
  // Keep one lookup in the pool and coalesce queued hints in memory.
  async function drain(): Promise<void> {
    for (const [key, hint] of pending) {
      pending.delete(key);
      try {
        const nodes = await reactivateHistoricPathNodeBatch(query, {
          hints: hint.hashes, sizeBytes: hint.sizeBytes, network: hint.network,
        });
        for (const node of nodes) emitNodeUpsert({ ...node });
      } catch (error) {
        console.error('[mqtt] path evidence error:', (error as Error).message);
      } finally {
        retainedPrefixes -= hint.hashes.size;
        postPersistInFlightGauge.set(retainedPrefixes);
      }
    }
  }

  function dispatch(): void {
    timer = undefined;
    if (active || !pending.size) return;
    active = drain().finally(() => {
      active = undefined;
      if (pending.size && !closed) timer ??= setTimeout(dispatch, RELAY_HINT_BATCH_MS).unref();
    });
  }

  function schedule(args: PostPersistFollowUpArgs): void {
    if (closed) return;

    // Path caches need every post-commit hint, even when historic node lookups
    // have filled their own capacity. A live publisher never delays PUBACK.
    if (observePath) {
      try { observePath(makePathObservation(args)); }
      catch (error) { console.error('[path] observation notice failed:', (error as Error).message); }
    }

    const { decodedPathHashSizeBytes, decodedRouteType, network, path } = args;
    if ((decodedPathHashSizeBytes !== 2 && decodedPathHashSizeBytes !== 3)
      || (decodedRouteType !== 0 && decodedRouteType !== 1) || !path?.length) return;
    // Keep networks and prefix widths independent. Several arrivals can update
    // the same queued prefix even when capacity for additional prefixes is full.
    const seenAt = Date.now();
    const key = JSON.stringify([network, decodedPathHashSizeBytes]);
    const hint = pending.get(key) ?? { hashes: new Map<string, number>(), network, sizeBytes: decodedPathHashSizeBytes };
    let refused = false;
    for (const rawHash of path) {
      const hash = normalizeHistoricPathPrefix(rawHash, decodedPathHashSizeBytes);
      if (!hash) continue;
      const previous = hint.hashes.get(hash);
      if (previous === undefined) {
        if (retainedPrefixes >= MAX_RETAINED_PREFIXES) {
          refused = true;
          continue;
        }
        retainedPrefixes++;
      }
      hint.hashes.set(hash, Math.max(previous ?? seenAt, seenAt));
    }
    if (refused) postPersistDroppedTotal.inc();
    if (!hint.hashes.size) return;
    pending.set(key, hint);
    postPersistInFlightGauge.set(retainedPrefixes);
    if (!active) timer ??= setTimeout(dispatch, RELAY_HINT_BATCH_MS).unref();
  }

  return {
    schedule,
    async close() {
      closed = true;
      if (timer) clearTimeout(timer);
      do {
        dispatch();
        await active;
      } while (pending.size);
    },
  };
}
export type CommittedFollowUps = ReturnType<typeof createCommittedFollowUps>;
