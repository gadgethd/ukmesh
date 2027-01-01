import type { PublicChannelConfig } from './publicChannelConfig.js';
import type { PublicChannelStore, PendingLookup, PruneResult } from './publicChannelStore.js';
import { recordVerification, type PublicChannelCheckResult } from './publicChannelCheck.js';
import { verifyPacketCandidates } from './publicChannelVerify.js';

// ---------------------------------------------------------------------------
// Bounded background verification slice.
//
// The worker container has CPU/memory/blkio limits in compose; this module
// also enforces cooperative limits so a single lookup cannot monopolise the
// process: a slice stops at workerMaxRowsPerSlice or workerCpuSliceMs,
// whichever comes first, and leaves unfinished lookups pending.
// ---------------------------------------------------------------------------

export interface WorkerSliceOptions {
  now?: () => number;
  nowPerf?: () => number;
}

export interface WorkerSliceStats {
  startedAt: number;
  elapsedMs: number;
  processed: number;
  matches: number;
  negatives: number;
  deferred: number;
  alreadyCached: number;
  pendingRemaining: number;
  pruned: PruneResult;
}

export type PendingOutcome =
  | { status: 'processed'; result: PublicChannelCheckResult }
  | { status: 'alreadyCached' }
  | { status: 'deferred' };

export function verifyPendingLookup(
  store: PublicChannelStore,
  config: PublicChannelConfig,
  row: PendingLookup,
  options: { now: number; deadlinePerf?: number; nowPerf?: () => number },
): PendingOutcome {
  const version = store.registryVersion();
  if (store.getVerifiedMatch(row.packetKey, version) || store.getNegative(row.packetKey, options.now, version)) {
    store.deletePending(row.packetKey);
    return { status: 'alreadyCached' };
  }
  const hashHex = row.channelHash.toString(16).padStart(2, '0').toUpperCase();
  const candidateCount = store.countCandidates(row.channelHash);
  if (candidateCount > config.maxCandidatesPerLookup) {
    store.putNegative(row.packetKey, 'ambiguous', options.now, config.negativeTtlMs, version);
    store.deletePending(row.packetKey);
    return { status: 'processed', result: undefined };
  }
  if (candidateCount === 0) {
    store.putNegative(row.packetKey, 'none', options.now, config.negativeTtlMs, version);
    store.deletePending(row.packetKey);
    return { status: 'processed', result: undefined };
  }
  const candidates = store.candidatesForHash(row.channelHash, candidateCount);
  if (candidates.length !== candidateCount || store.registryVersion() !== version) {
    store.deferPending(row.packetKey, options.now);
    return { status: 'deferred' };
  }
  const result = verifyPacketCandidates(row.rawHex, hashHex, candidates, {
    deadlinePerf: options.deadlinePerf,
    nowPerf: options.nowPerf,
  });
  if (result.status === 'deferred') {
    store.deferPending(row.packetKey, options.now);
    return { status: 'deferred' };
  }
  const checked = recordVerification(store, config, row.packetKey, result, options.now, version);
  store.deletePending(row.packetKey);
  return { status: 'processed', result: checked };
}

const EMPTY_PRUNE: PruneResult = {
  expiredNegative: 0, staleNegative: 0, staleVerified: 0, excessVerified: 0,
  excessNegative: 0, expiredPending: 0, excessPending: 0,
};

export function runPublicChannelWorkerSlice(
  store: PublicChannelStore,
  config: PublicChannelConfig,
  options: WorkerSliceOptions = {},
): WorkerSliceStats {
  const now = options.now ?? (() => Date.now());
  const nowPerf = options.nowPerf ?? (() => performance.now());
  const startedAt = now();
  const startedPerf = nowPerf();
  const deadlinePerf = startedPerf + config.workerCpuSliceMs;
  let processed = 0;
  let matches = 0;
  let negatives = 0;
  let deferred = 0;
  let alreadyCached = 0;

  while (processed < config.workerMaxRowsPerSlice && nowPerf() < deadlinePerf) {
    const batch = store.pendingBatch(1);
    if (batch.length === 0) break;
    const row = batch[0]!;
    const outcome = verifyPendingLookup(store, config, row, {
      now: now(), deadlinePerf, nowPerf,
    });
    if (outcome.status === 'deferred') {
      deferred += 1;
      break;
    }
    if (outcome.status === 'alreadyCached') {
      alreadyCached += 1;
      processed += 1;
      continue;
    }
    processed += 1;
    if (outcome.result === 'excluded' || outcome.result === undefined) negatives += 1;
    else matches += 1;
  }

  let pruned = EMPTY_PRUNE;
  if (nowPerf() < deadlinePerf) pruned = store.prune(now(), 200);

  return {
    startedAt,
    elapsedMs: Math.max(0, Math.round((nowPerf() - startedPerf) * 100) / 100),
    processed,
    matches,
    negatives,
    deferred,
    alreadyCached,
    pendingRemaining: store.pendingCount(),
    pruned,
  };
}

export interface ListRefreshReport {
  refreshedAt: number;
  imported: number;
  changed: number;
  errors: string[];
}

/** Refresh built-in and configured lists; failures are reported, not fatal. */
export function syncPublicChannelLists(
  store: PublicChannelStore,
  config: PublicChannelConfig,
  now = Date.now(),
): ListRefreshReport {
  const errors: string[] = [];
  let imported = 0;
  let changed = 0;
  try {
    for (const result of store.refreshBuiltinSources(now)) {
      imported += 1;
      if (result.changed) changed += 1;
      if (result.errors.length > 0) errors.push(`${result.source}: ${result.errors[0]!.message}`);
    }
  } catch (error) {
    errors.push(`builtin: ${error instanceof Error ? error.message : String(error)}`);
  }
  for (const [kind, files] of [
    ['published', config.publishedLists],
    ['operator', config.operatorLists],
  ] as const) {
    const used = new Set<string>();
    for (const file of files) {
      try {
        const base = file.split(/[\\/]/).pop() ?? 'list';
        let label = base;
        let suffix = 2;
        while (used.has(label)) { label = `${base}#${suffix}`; suffix += 1; }
        used.add(label);
        const result = store.syncListFile(kind, label, file, { now });
        imported += 1;
        if (result.changed) changed += 1;
        if (result.errors.length > 0) errors.push(`${result.source}: ${result.errors[0]!.message}`);
      } catch (error) {
        errors.push(`${file}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
  }
  return { refreshedAt: now, imported, changed, errors };
}
