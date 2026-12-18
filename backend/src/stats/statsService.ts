import { STATS_CACHE_POLICIES } from './cachePolicies.js';
import type { StatsRepository } from './statsRepository.js';
import { readInitialVisibilityGeneration } from '../privacy/initialGeneration.js';
import { statsRecomputeDuration, statsRecomputeTotal } from '../metrics/stats.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { CHART_VISIBILITY_CHECK_MS, createChartService, type ChartServiceDeps } from './chartService.js';
import { countryFromLatLon } from './regionHealth.js';
import { MAX_UNIQUE_STATS_INFLIGHT, StatsWorkOverloadedError } from './statsWork.js';

export { computeRegionHealth } from './regionHealth.js';
export { StatsWorkOverloadedError } from './statsWork.js';

type StatsServiceDeps = ChartServiceDeps & {
  statsCache: Map<string, { ts: number; data: unknown }>;
  statsCacheTtlMs: number;
  repository: StatsRepository;
  getPublicVisibilityGeneration: () => Promise<number>;
};

export function createStatsService(deps: StatsServiceDeps) {
  const { statsCache, statsCacheTtlMs, repository, getPublicVisibilityGeneration } = deps;
  let activeObserverWork = 0;
  const admitObserverWork = () => {
    if (activeObserverWork >= MAX_UNIQUE_STATS_INFLIGHT) throw new StatsWorkOverloadedError();
    activeObserverWork += 1;
    return () => { activeObserverWork -= 1; };
  };
  const charts = createChartService(deps, admitObserverWork, () => initialStatsWarmup);

  // Coordination-only maps have a hard admission cap below and entries are
  // removed in both resolve and reject paths.
  const statsInflight = new Map<string, Promise<unknown>>();
  const liveObserverCache = new BoundedTtlMap<string, { generatedAt: string; windowMinutes: number; visibilityGeneration: number;
    regions: Array<{ iata: string; activeObservers: number; lastPacketAt: string }> }>(STATS_CACHE_POLICIES.liveObserverCache);
  const liveObserverInflight = new Map<string, Promise<unknown>>();

  async function getLiveObserverRegions(network: string | undefined, observer: string | undefined): Promise<unknown> {
    const generation = await getPublicVisibilityGeneration();
    const key = `${network ?? 'ukmesh'}:${observer ?? ''}:v${generation}`;
    const cached = liveObserverCache.get(key);
    if (cached) return cached;
    const existing = liveObserverInflight.get(key);
    if (existing) return existing;
    if (liveObserverInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) throw new StatsWorkOverloadedError();
    const work = repository.fetchLiveObserverRegions(network, observer).then(async (result) => {
      if (await getPublicVisibilityGeneration() !== generation) throw new Error('observer visibility changed during refresh');
      const data = { generatedAt: new Date().toISOString(), windowMinutes: 15, visibilityGeneration: generation,
        regions: result.rows.map(row => ({ iata: row.iata,
          activeObservers: Number(row.active_observers), lastPacketAt: new Date(row.last_packet_at).toISOString() })) };
      if (!closed) liveObserverCache.set(key, data);
      return data;
    }).finally(() => { liveObserverInflight.delete(key); });
    liveObserverInflight.set(key, work);
    return work;
  }
  // Observer activity runs an expensive per-packet aggregation; cache + single-
  // flight it (mirroring getStatsSummary) so concurrent/rapid polls can't pile
  // up identical queries and saturate the database CPU.
  const observerActivityCache = new BoundedTtlMap<string, {
    ts: number;
    data: unknown;
  }>(STATS_CACHE_POLICIES.observerActivityCache, { ttlMs: Math.max(statsCacheTtlMs * 5, 5 * 60_000) });
  const observerActivityInflight = new Map<string, Promise<unknown>>();
  let closed = false;
  let warmupStarted = false;
  const warmTimers = new Set<ReturnType<typeof setTimeout>>();
  let settleInitialDelay: (() => void) | undefined;
  let initialStatsWarmup: Promise<void> | undefined;
  function startSummaryWarmup(): void {
    if (closed || warmupStarted) return;
    warmupStarted = true;
    const warmupNetworks = (process.env['WARMUP_NETWORKS'] ?? 'ukmesh,test')
      .split(',').map((s: string) => s.trim()).filter(Boolean);

    const warmStats = async () => {
      for (const net of warmupNetworks) {
        if (closed) return;
        await getStatsSummary(net, undefined).catch(() => { /* best-effort */ });
      }
    };

    initialStatsWarmup = new Promise<void>((resolve) => {
      settleInitialDelay = resolve;
      const timer = setTimeout(() => { warmTimers.delete(timer); resolve(); }, 5_000);
      timer.unref();
      warmTimers.add(timer);
    }).then(warmStats);
    const statsTimer = setInterval(() => void warmStats(), statsCacheTtlMs);
    statsTimer.unref();
    warmTimers.add(statsTimer);
    const chartTimer = setInterval(() => void charts.refreshChartsAfterVisibilityChange(), CHART_VISIBILITY_CHECK_MS);
    chartTimer.unref();
    warmTimers.add(chartTimer);
  }

  async function computeStatsSummary(network: string | undefined, observer: string | undefined): Promise<unknown> {
    const {
      mqttCount,
      packetCount,
      staleCount,
      mapNodeCount,
      totalNodeCount,
      longestHopCount,
      nodesDayCount,
      internationalCount, internationalAsOf,
    } = await repository.fetchStatsSummary(network, observer);

    const intlRow = (internationalCount.rows[0] as any);
    const intlTotalAdverts = Number(intlRow?.total_adverts ?? 0);
    const intlConfirmed = intlTotalAdverts >= 20;
    const intlLat = intlRow?.last_lat != null ? Number(intlRow.last_lat) : null;
    const intlLon = intlRow?.last_lon != null ? Number(intlRow.last_lon) : null;
    const intlCountry = intlConfirmed && intlLat != null && intlLon != null
      ? countryFromLatLon(intlLat, intlLon)
      : null;

    return {
      mqttNodes: Number((mqttCount.rows[0] as any)?.count ?? 0),
      staleNodes: Number((staleCount.rows[0] as any)?.count ?? 0),
      packetsDay: Number((packetCount.rows[0] as any)?.count ?? 0),
      mapNodes: Number((mapNodeCount.rows[0] as any)?.count ?? 0),
      nodesDay: Number((nodesDayCount.rows[0] as any)?.count ?? 0),
      totalNodes: Number((totalNodeCount.rows[0] as any)?.count ?? 0),
      longestHop: Number((longestHopCount.rows[0] as any)?.count ?? 0),
      longestHopHash: ((longestHopCount.rows[0] as any)?.hash as string | undefined) ?? null,
      // Keep legacy numeric responses stable. New clients only present a
      // measured zero when this scope has sufficient public evidence.
      internationalStatus: intlConfirmed ? 'reported' : 'below-threshold',
      internationalAsOf,
      internationalNodes: intlConfirmed ? Number(intlRow?.count_connected ?? 0) : 0,
      internationalLastSeen: intlConfirmed ? ((intlRow?.last_seen_at as string | null) ?? null) : null,
      internationalLastCountry: intlCountry,
    };
  }

  async function getStatsSummary(network: string | undefined, observer: string | undefined, initialGeneration?: number): Promise<unknown> {
    if (observer) {
      const releaseObserverWork = admitObserverWork();
      try {
        for (let attempt = 0; attempt < 2; attempt += 1) {
          const visibilityGeneration = await readInitialVisibilityGeneration(getPublicVisibilityGeneration, attempt === 0 ? initialGeneration : undefined);
          const data = await computeStatsSummary(network, observer);
          if (await getPublicVisibilityGeneration() === visibilityGeneration) return data;
        }
        throw new Error('statistics privacy generation changed during observer computation');
      } finally {
        releaseObserverWork();
      }
    }
    const scope = `${network ?? 'ukmesh'}`;
    const visibilityGeneration = await readInitialVisibilityGeneration(getPublicVisibilityGeneration, initialGeneration);
    const key = `${scope}:v${visibilityGeneration}`;
    const cached = statsCache.get(key);
    if (cached && Date.now() - cached.ts < statsCacheTtlMs) {
      return cached.data;
    }

    const inflight = statsInflight.get(key);
    if (inflight) return cached ? cached.data : inflight;
    if (statsInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) {
      if (cached) return cached.data;
      throw new StatsWorkOverloadedError();
    }

    const metricNetwork = scope;
    const stopTimer = statsRecomputeDuration.startTimer({ network: metricNetwork });
    const promise = computeStatsSummary(network, observer).then(async (data) => {
      if (await getPublicVisibilityGeneration() !== visibilityGeneration) {
        throw new Error('statistics privacy generation changed before cache publication');
      }
      stopTimer({ status: 'success' });
      statsRecomputeTotal.inc({ network: metricNetwork, status: 'success' });
      if (!closed) statsCache.set(key, { ts: Date.now(), data });
      statsInflight.delete(key);
      return data;
    }).catch((err) => {
      stopTimer({ status: 'failed' });
      statsRecomputeTotal.inc({ network: metricNetwork, status: 'failed' });
      statsInflight.delete(key);
      throw err;
    });

    statsInflight.set(key, promise);
    if (cached) {
      void promise.catch(() => { /* retain the last successful value */ });
      return cached.data;
    }
    return promise;
  }

  async function getObserverActivity(network: string | undefined, initialGeneration?: number): Promise<unknown> {
    const generation = await readInitialVisibilityGeneration(getPublicVisibilityGeneration, initialGeneration);
    const key = `${network ?? 'ukmesh'}:v${generation}`;
    const cached = observerActivityCache.get(key);
    if (cached && Date.now() - cached.ts < statsCacheTtlMs) {
      return cached.data;
    }

    const inflight = observerActivityInflight.get(key);
    if (inflight) return cached ? cached.data : inflight;
    if (observerActivityInflight.size >= MAX_UNIQUE_STATS_INFLIGHT) {
      if (cached) return cached.data;
      throw new StatsWorkOverloadedError();
    }

    const promise = repository.fetchObserverActivity(network)
      .then(async (result) => {
        if (await getPublicVisibilityGeneration() !== generation) {
          throw new Error('observer activity privacy generation changed before publication');
        }
        const data = result.rows.map((r) => ({ ...r, rx_24h: Number(r.rx_24h), tx_24h: Number(r.tx_24h) }));
        if (!closed) observerActivityCache.set(key, { ts: Date.now(), data });
        observerActivityInflight.delete(key);
        return data;
      })
      .catch((err) => {
        observerActivityInflight.delete(key);
        throw err;
      });

    observerActivityInflight.set(key, promise);
    if (cached) {
      void promise.catch(() => { /* retain the last successful value */ });
      return cached.data;
    }
    return promise;
  }

  return {
    close() {
      if (closed) return;
      closed = true;
      for (const timer of warmTimers) clearTimeout(timer);
      warmTimers.clear();
      charts.close();
      settleInitialDelay?.();
      for (const cache of [observerActivityCache, liveObserverCache]) { cache.shutdown(); cache.clear(); }
      observerActivityInflight.clear(); liveObserverInflight.clear(); statsInflight.clear();
    },
    prepareChartSnapshot: charts.prepareChartSnapshot,
    startSummaryWarmup,
    getCharts: charts.getCharts,
    getStatsSummary,
    getObserverActivity,
    getLiveObserverRegions,
  };
}
