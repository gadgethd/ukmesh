import { loadStoredChartSnapshot, saveStoredChartSnapshot } from './chartSnapshot.js';
import { createChartQueries } from './chartQueries.js';
import { createStatsQueryBudget, type StatsRepositoryDeps } from './statsQueryBudget.js';
import { createSummaryQueries } from './summaryQueries.js';

export { bindChartSnapshot, compareAggregateShadowRows } from './chartQueries.js';
export type { AggregateShadowRowComparison } from './chartQueries.js';
export type StatsRepository = ReturnType<typeof createStatsRepository>;

export function createPublicStatsRepository(deps: Pick<StatsRepositoryDeps, 'query' | 'networkFilters' | 'backfillQuery'>) {
  return createStatsRepository({ ...deps, aggregateReadsEnabled: false });
}

export function createStatsRepository({ query: execute, ...deps }: StatsRepositoryDeps) {
  // A single budget owns admission across summary, chart and snapshot queries.
  const budget = createStatsQueryBudget({ query: execute, backfillQuery: deps.backfillQuery });
  const { query } = budget;

  async function loadChartSnapshot(scope: string, visibilityGeneration: number) {
    return loadStoredChartSnapshot(query, scope, visibilityGeneration);
  }

  async function saveChartSnapshot(
    scope: string,
    payload: unknown,
    visibilityGeneration: number,
    maxAgeMs: number,
  ): Promise<boolean> {
    return saveStoredChartSnapshot(
      query,
      scope,
      payload,
      visibilityGeneration,
      maxAgeMs,
    );
  }

  return {
    loadChartSnapshot,
    saveChartSnapshot,
    ...createSummaryQueries(query, deps.networkFilters),
    ...createChartQueries(deps, budget),
  };
}
