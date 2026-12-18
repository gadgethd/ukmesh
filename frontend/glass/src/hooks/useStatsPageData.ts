import { useEffect, useState } from 'react';
import type { ChartData } from '../components/stats/StatsPrimitives.js';
import { fetchJson, statsEndpoint, uncachedEndpoint, withScopeParams } from '../utils/api.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import { isChartSnapshot } from '../pages/statsState.js';
import { cutoff, isCount, isOverview, matchesNetwork, type OverviewData } from '../pages/statsWindow.js';
import { useVisibilityPoll } from './useVisibilityPoll.js';

const STATS_REFRESH_MS = 5 * 60 * 1_000;
const STATS_TIMEOUT_MS = 15_000;

type Result<T> = { key: string; data?: T; failed: boolean; checkedAt?: number };

function useNetworkData<T>(scope: PublicScope, path: string, validate: (value: unknown) => value is T) {
  const [result, setResult] = useState<Result<T>>();
  const [refreshing, setRefreshing] = useState(false);
  const key = scopeKey(scope);
  const current = result?.key === key ? result : undefined;
  const ready = scopeIsReady(scope);

  const reload = useVisibilityPoll(async signal => {
    setRefreshing(true);
    const payload = await fetchJson<unknown>(
      uncachedEndpoint(path),
      { cache: 'no-store', signal },
      { timeoutMs: STATS_TIMEOUT_MS, maxBytes: 8 * 1024 * 1024 },
    );
    if (signal.aborted) return;
    if (!validate(payload)) {
      // A different visibility generation must invalidate any prior figures.
      if (payload && typeof payload === 'object' && 'snapshot' in payload && !matchesNetwork(payload, scope)) {
        setResult({ key, failed: true });
      }
      throw new Error('Invalid statistics response');
    }
    setResult({ key, data: payload, checkedAt: Date.now(), failed: false });
    setRefreshing(false);
  }, {
    scopeKey: key,
    enabled: ready,
    intervalMs: STATS_REFRESH_MS,
    timeoutMs: STATS_TIMEOUT_MS,
    onError: () => {
      setResult(prior => ({ ...(prior?.key === key ? prior : {}), key, failed: true }));
      setRefreshing(false);
    },
  });

  return {
    data: current?.data,
    checkedAt: current?.checkedAt,
    loading: ready && !current,
    refreshing,
    failed: !ready || !!current?.failed,
    reload: ready ? reload : () => window.location.reload(),
  };
}

// Network charts refresh on the API's 30-minute cadence. A stored snapshot
// may still be returned while that work runs or after it failed.
function useChartAge(data?: OverviewData) {
  const windowEnd = data && cutoff(data);
  const [expiredEnd, setExpiredEnd] = useState<number>();
  useEffect(() => {
    if (windowEnd == null) return;
    const delay = windowEnd + 30 * 60_000 - Date.now();
    if (delay <= 0) {
      setExpiredEnd(windowEnd);
      return;
    }
    const timer = window.setTimeout(() => setExpiredEnd(windowEnd), delay);
    return () => window.clearTimeout(timer);
  }, [windowEnd]);
  return { windowEnd, stale: windowEnd != null && expiredEnd === windowEnd };
}

// The headline and the hourly chart must be drawn from the same cached response.
export function useOverviewData(scope: PublicScope) {
  const result = useNetworkData(scope, withScopeParams('/api/stats/charts?sections=overview', scope),
    (payload): payload is OverviewData => isOverview(payload, scope));
  return { ...result, ...useChartAge(result.data) };
}
export type OverviewResult = ReturnType<typeof useOverviewData>;

export function useStatsPageData(scope: PublicScope) {
  const result = useNetworkData(scope, withScopeParams('/api/stats/charts', scope),
    (payload): payload is ChartData & OverviewData =>
      isOverview(payload, scope) && isChartSnapshot(payload, scope.privacyGeneration)
      && isCount(payload.summary.totalPackets7d) && isCount(payload.summary.peakHourCount));
  return { ...result, ...useChartAge(result.data) };
}
export type StatsPageData = ReturnType<typeof useStatsPageData>;

type Inventory = {
  totalNodes: number;
  longestHop?: number;
  internationalAsOf?: string;
  internationalNodes?: number;
  internationalStatus?: 'reported' | 'below-threshold';
};

function isInventory(value: unknown): value is Inventory {
  const data = value as Inventory | null;
  return isCount(data?.totalNodes) && (data.longestHop == null || isCount(data.longestHop))
    && (data.internationalAsOf == null || Number.isFinite(Date.parse(data.internationalAsOf)))
    && (data.internationalStatus == null || data.internationalStatus === 'below-threshold'
      || (data.internationalStatus === 'reported' && isCount(data.internationalNodes)));
}

export function useInventory(scope: PublicScope) {
  const result = useNetworkData(scope, statsEndpoint(scope), isInventory);
  const asOf = result.data?.internationalAsOf;
  return { ...result, asOf: asOf ? Date.parse(asOf) : result.checkedAt };
}
