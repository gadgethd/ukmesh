import type { QueryResultRow } from 'pg';
import type { NetworkFilters } from '../platform/query/networkFilters.js';

export type QueryFn = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
  signal?: AbortSignal,
) => Promise<{ rows: T[] }>;

type QueryLimits = {
  durationBudgetMs: number;
  timeoutMs: number;
};

export type StatsRepositoryDeps = {
  networkFilters: (network?: string, observer?: string, opts?: { includePrivacy?: boolean }) => NetworkFilters;
  query: QueryFn;
  backfillQuery?: QueryFn;
  aggregateReadsEnabled?: boolean;
  aggregateShadowEnabled?: boolean;
  aggregateReadNetworks?: readonly string[];
  aggregateShadowNetworks?: readonly string[];
};

function settingInteger(name: string, fallback: number, minimum: number, maximum: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
    console.error(`[stats-query-budget] invalid ${name}; using ${fallback}`);
    return fallback;
  }
  return parsed;
}

export function createStatsQueryBudget(deps: Pick<StatsRepositoryDeps, 'query' | 'backfillQuery'>) {
  const chartLimits = {
    durationBudgetMs: settingInteger('STATS_QUERY_DURATION_BUDGET_MS', 60_000, 1_000, 600_000),
    timeoutMs: settingInteger('STATS_CHART_QUERY_TIMEOUT_MS', 120_000, 1_000, 300_000),
  };
  const backfillLimits = {
    durationBudgetMs: settingInteger('STATS_BACKFILL_DURATION_BUDGET_MS', 300_000, 60_000, 900_000),
    timeoutMs: settingInteger('STATS_BACKFILL_QUERY_TIMEOUT_MS', 360_000, 120_000, 900_000),
  };
  const maxResultRows = settingInteger('STATS_CHART_MAX_RESULT_ROWS', 100_000, 1, 1_000_000);
  const queryConcurrency = Math.max(
    1,
    Math.min(8, Math.trunc(Number(process.env['STATS_DB_QUERY_CONCURRENCY'] ?? 2) || 2)),
  );
  let activeQueries = 0;
  const queryWaiters: Array<() => void> = [];

  const acquireQuerySlot = async (): Promise<void> => {
    if (activeQueries < queryConcurrency) {
      activeQueries += 1;
      return;
    }
    await new Promise<void>((resolve) => queryWaiters.push(resolve));
  };

  const releaseQuerySlot = (): void => {
    const next = queryWaiters.shift();
    if (next) {
      next();
      return;
    }
    activeQueries = Math.max(0, activeQueries - 1);
  };

  function enforceQueryBudget(source: string, returnedRows: number, durationMs?: number,
    durationBudgetMs = chartLimits.durationBudgetMs) {
    if ((durationMs ?? 0) <= durationBudgetMs && returnedRows <= maxResultRows) return;
    console.error('[stats-query-budget] exceeded', {
      source,
      durationMs,
      durationBudgetMs,
      returnedRows,
      returnedRowBudget: maxResultRows,
    });
    throw new Error('STATS_QUERY_BUDGET_EXCEEDED');
  }

  function chartRows<T extends QueryResultRow>(name: string, value: T[] | undefined): T[] {
    const rows = value ?? [];
    enforceQueryBudget(name, rows.length);
    return rows;
  }

  async function runBoundedQuery<T extends QueryResultRow>(
    { durationBudgetMs, timeoutMs }: QueryLimits,
    text: string,
    params?: unknown[],
    parentSignal?: AbortSignal,
    execute = deps.query,
  ): Promise<{ rows: T[] }> {
    const controller = new AbortController();
    const startedAt = performance.now();
    let timeoutFired = false;
    let acquired = false;
    const abortFromParent = () => controller.abort(parentSignal?.reason);
    if (parentSignal?.aborted) abortFromParent();
    else parentSignal?.addEventListener('abort', abortFromParent, { once: true });
    const timeout = setTimeout(() => {
      timeoutFired = true;
      controller.abort(new Error(`STATS_QUERY_TIMEOUT_${timeoutMs}MS`));
    }, timeoutMs);
    try {
      await acquireQuerySlot();
      acquired = true;
      controller.signal.throwIfAborted();
      const result = await execute<T>(text, params, controller.signal);
      const durationMs = Math.round(performance.now() - startedAt);
      const source = text.match(/\bFROM\s+([a-z_][a-z0-9_.]*)/i)?.[1] ?? 'unknown';
      enforceQueryBudget(source, result.rows.length, durationMs, durationBudgetMs);
      return result;
    } catch (error) {
      const durationMs = Math.round(performance.now() - startedAt);
      if (timeoutFired || durationMs > durationBudgetMs) {
        const source = text.match(/\bFROM\s+([a-z_][a-z0-9_.]*)/i)?.[1] ?? 'unknown';
        console.error('[stats-query-budget] query failed after budget', {
          source,
          durationMs,
          durationBudgetMs,
          queryTimeoutMs: timeoutMs,
        });
      }
      throw error;
    } finally {
      clearTimeout(timeout);
      parentSignal?.removeEventListener('abort', abortFromParent);
      if (acquired) releaseQuerySlot();
    }
  }
  const query: QueryFn = (text, params, signal) => runBoundedQuery(chartLimits, text, params, signal);
  const backfillQuery: QueryFn = (text, params, signal) =>
    runBoundedQuery(backfillLimits, text, params, signal, deps.backfillQuery);

  return { query, backfillQuery, chartLimits, backfillLimits, chartRows, runBoundedQuery, enforceQueryBudget };
}
