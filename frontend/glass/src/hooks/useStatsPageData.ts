import { useEffect, useRef, useState } from 'react';
import { overviewReading, statisticsReading, type NetworkStatistics } from './chartReadings.js';
import { fetchJson, statsEndpoint, uncachedEndpoint, withScopeParams } from '../utils/api.js';
import { scopeIsReady, scopeKey, type PublicScope } from '../utils/scope.js';
import { cutoff, isCount, matchesNetwork, type OverviewData } from '../pages/statsWindow.js';
import { useVisibilityPoll } from './useVisibilityPoll.js';

const STATS_REFRESH_MS = 5 * 60 * 1_000;
const STATS_TIMEOUT_MS = 15_000;

type Result<T> = { key: string; data?: T; failed: boolean; checkedAt?: number };
type Chart = { overview: OverviewData; full?: NetworkStatistics };
type ChartView<T> = { read: (chart: Chart) => T | undefined; save: (data: T) => Chart };

// Home, Back and source changes can remount the same chart several times
// in seconds. Keep just one validated response in this tab. The full chart
// includes the overview, but the overview cannot supply Statistics.
const REUSE_MS = 30_000;
let recentChart: { key: string; chart: Chart; checkedAt: number } | undefined;
let forgetChart: number | undefined;
function clearChart() {
  window.clearTimeout(forgetChart);
  recentChart = undefined;
}

function useNetworkData<T>(
  scope: PublicScope, path: string, read: (value: unknown, scope: PublicScope) => T | undefined, view?: ChartView<T>,
) {
  const [result, setResult] = useState<Result<T>>();
  const [refreshing, setRefreshing] = useState(false);
  const firstPoll = useRef(document.visibilityState === 'visible');
  const key = scopeKey(scope);
  const current = result?.key === key ? result : undefined;
  const ready = scopeIsReady(scope);

  useEffect(() => {
    if (view && !ready) clearChart();
  }, [ready, view]);

  const reload = useVisibilityPoll(async signal => {
    // A real refresh (including returning to a hidden tab) must go to the API.
    const opening = firstPoll.current;
    firstPoll.current = false;
    if (opening && view && recentChart) {
      const age = Date.now() - recentChart.checkedAt;
      const data = recentChart.key === key && age >= 0 && age < REUSE_MS ? view.read(recentChart.chart) : undefined;
      if (data !== undefined) {
        setResult({ key, data, checkedAt: recentChart.checkedAt, failed: false });
        setRefreshing(false);
        return;
      }
    }
    if (view) clearChart();
    setRefreshing(true);
    const payload = await fetchJson<unknown>(
      uncachedEndpoint(path),
      { cache: 'no-store', signal },
      { timeoutMs: STATS_TIMEOUT_MS, maxBytes: 8 * 1024 * 1024 },
    );
    if (signal.aborted) return;
    const data = read(payload, scope);
    if (data === undefined) {
      // A different visibility generation must invalidate any prior figures.
      if (payload && typeof payload === 'object' && 'snapshot' in payload && !matchesNetwork(payload, scope)) {
        setResult({ key, failed: true });
      }
      throw new Error('Invalid statistics response');
    }
    const checkedAt = Date.now();
    if (view) {
      clearChart();
      recentChart = { key, chart: view.save(data), checkedAt };
      forgetChart = window.setTimeout(clearChart, REUSE_MS);
    }
    setResult({ key, data, checkedAt, failed: false });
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

const homeView: ChartView<OverviewData> = {
  read: chart => chart.overview, save: overview => ({ overview }),
};
const statisticsView: ChartView<NetworkStatistics> = {
  read: chart => chart.full, save: full => ({ overview: full, full }),
};

// The headline and the hourly chart must be drawn from the same cached response.
export function useOverviewData(scope: PublicScope) {
  const result = useNetworkData(scope, withScopeParams('/api/stats/charts?sections=overview', scope), overviewReading, homeView);
  return { ...result, ...useChartAge(result.data) };
}
export type OverviewResult = ReturnType<typeof useOverviewData>;

export function useStatsPageData(scope: PublicScope) {
  const result = useNetworkData(scope, withScopeParams('/api/stats/charts', scope), statisticsReading, statisticsView);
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
  const result = useNetworkData(scope, statsEndpoint(scope), value => isInventory(value) ? value : undefined);
  const asOf = result.data?.internationalAsOf;
  return { ...result, asOf: asOf ? Date.parse(asOf) : result.checkedAt };
}
