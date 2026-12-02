import { reactivateHistoricPathNodes } from '../repositories/pathEvidence.js';
import { postPersistDroppedTotal, postPersistInFlightGauge } from '../metrics/ingest.js';
import { makePathObservation, type PathObservation } from '../path-beta/observation.js';
import type { DatabaseQueryFn } from '../db/contracts.js';
import type { IngestEvents } from './events.js';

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
  const maxInFlight = 64;
  type Hint = { hashes: Set<string>; sizeBytes: number; network: string; seenAt: number; count: number };
  const pending = new Map<string, Hint>();
  let immediate: NodeJS.Immediate | undefined;
  let inFlight = 0;
  let closed = false;

  // Historic hints share the ingest connection pool with packet writes.
  // Keep one lookup in the pool and coalesce queued hints in memory.
  async function drain(): Promise<void> {
    for (const [key, hint] of pending) {
      pending.delete(key);
      try {
        const nodes = await reactivateHistoricPathNodes(query, {
          pathHashes: [...hint.hashes], sizeBytes: hint.sizeBytes, seenAt: new Date(hint.seenAt),
          // Flood and TransportFlood both provide observed relay evidence.
          routeType: 0, network: hint.network,
        });
        for (const node of nodes) emitNodeUpsert({ ...node });
      } catch (error) {
        console.error('[mqtt] path evidence error:', (error as Error).message);
      } finally {
        inFlight -= hint.count;
        postPersistInFlightGauge.set(inFlight);
      }
    }
  }

  function dispatch(): void {
    immediate = undefined;
    if (active || !pending.size) return;
    active = drain().finally(() => {
      active = undefined;
      if (pending.size && !closed) immediate ??= setImmediate(dispatch);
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
    if (inFlight >= maxInFlight) {
      postPersistDroppedTotal.inc();
      return;
    }

    // Updates at an identical instant set the same last_path_evidence_at.
    // Keep different networks, prefix widths and observation times independent.
    const seenAt = Date.now();
    const key = JSON.stringify([network, decodedPathHashSizeBytes, seenAt]);
    let hint = pending.get(key);
    if (!hint) {
      hint = { hashes: new Set(), network, sizeBytes: decodedPathHashSizeBytes, seenAt, count: 0 };
      pending.set(key, hint);
    }
    for (const hash of path) hint.hashes.add(hash);
    hint.count++;
    postPersistInFlightGauge.set(++inFlight);
    if (!active) immediate ??= setImmediate(dispatch);
  }

  return {
    schedule,
    async close() {
      closed = true;
      if (immediate) clearImmediate(immediate);
      do {
        dispatch();
        await active;
      } while (pending.size);
    },
  };
}
export type CommittedFollowUps = ReturnType<typeof createCommittedFollowUps>;
