import { useState } from 'react';
import type { ChartData } from '../components/stats/StatsPrimitives.js';
import { fetchJson, uncachedEndpoint, withScopeParams } from '../utils/api.js';
import { scopeKey, type PublicScope } from '../utils/scope.js';
import { isChartSnapshot, statsGeneratedAt } from '../pages/statsState.js';
import { useVisibilityPoll } from './useVisibilityPoll.js';

const STATS_REFRESH_MS = 5 * 60 * 1_000;
const STATS_TIMEOUT_MS = 15_000;

export function useStatsPageData(scope: PublicScope) {
  const [data, setData] = useState<ChartData | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(true);
  const key = scopeKey(scope);

  const refreshCharts = useVisibilityPoll(async (signal) => {
    setRefreshing(true);
    const payload = await fetchJson<unknown>(
      uncachedEndpoint(withScopeParams('/api/stats/charts', scope)),
      { cache: 'no-store', signal },
      { timeoutMs: STATS_TIMEOUT_MS, maxBytes: 8 * 1024 * 1024 },
    );
    if (signal.aborted) return;
    if (!isChartSnapshot(payload, scope.privacyGeneration)) {
      setData(null);
      throw new Error('Chart snapshot is missing or out of date');
    }
    setData(payload);
    setLoadError(null);
    setRefreshing(false);
  }, {
    scopeKey: key, intervalMs: STATS_REFRESH_MS, timeoutMs: STATS_TIMEOUT_MS,
    onError: () => {
      setLoadError('The latest chart update failed');
      setRefreshing(false);
    },
  });

  return {
    data,
    loading: !data && refreshing,
    refreshing,
    loadError,
    lastUpdatedAt: data ? statsGeneratedAt(data) : null,
    reload: refreshCharts,
  };
}

export type StatsPageData = ReturnType<typeof useStatsPageData>;
