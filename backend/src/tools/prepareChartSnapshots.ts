import { createPublicStatsService } from '../api/routes/stats.js';
import { CHARTS_CACHE_TTL_MS, CHARTS_CACHE_STALE_TTL_MS, STATS_CACHE_TTL_MS } from '../api/bootstrap/caches.js';
import { withHeavyWorkAdmission } from '../analysis/heavyWorkAdmission.js';
import { analyticsBackfillQuery, analyticsQuery, closeDb, pool, query } from '../db/runtime.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { readReadyVisibilityGeneration } from '../privacy/authority.js';
import { maskDecodedPathNodes } from '../stats/maskDecodedPathNodes.js';
import { OPERATION_PAIR_POLICY } from './operationPair.js';

const service = createPublicStatsService({
  statsCache: new Map(), statsCacheTtlMs: STATS_CACHE_TTL_MS,
  chartsCache: new Map(), chartsCacheTtlMs: CHARTS_CACHE_TTL_MS,
  chartsSnapshotStaleTtlMs: CHARTS_CACHE_STALE_TTL_MS, chartsInflight: new Map(),
  networkFilters, query, analyticsQuery, analyticsBackfillQuery, maskDecodedPathNodes,
  getPublicVisibilityGeneration: readReadyVisibilityGeneration,
  // Give an already-running refresh time to finish without holding a rollout
  // indefinitely when another process retains the analytical lock.
  runHeavyWork: (workload, task) => withHeavyWorkAdmission({
    pool, workload, task, requestRegionHandoff: true, signal: AbortSignal.timeout(10 * 60_000),
  }),
});

try {
  const minimumRemainingMs = process.argv.includes('--paired-operations')
    ? OPERATION_PAIR_POLICY.minSnapshotFreshMs + OPERATION_PAIR_POLICY.barrierTimeoutMs
    : 0;
  for (const network of ['ukmesh', 'test']) {
    await service.prepareChartSnapshot(network, minimumRemainingMs);
    console.log(`[stats] durable chart snapshot ready scope=${network}`);
  }
} catch (error) {
  console.error('[stats] public chart preparation failed', error instanceof Error ? error.message : 'unknown error');
  process.exitCode = 1;
} finally {
  service.close();
  await closeDb();
}
