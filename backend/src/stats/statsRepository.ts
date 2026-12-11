import type { QueryResultRow } from 'pg';
import type { NetworkFilters } from '../api/utils/networkFilters.js';
import { UKMESH_NETWORKS } from '../networks.js';
import {
  publicMapBasePredicate,
  publicMapFreshPredicate,
} from '../nodes/publicMap.js';
import { nodeEffectiveLastSeenSql } from '../nodes/presence.js';
import {
  loadStoredChartSnapshot,
  saveStoredChartSnapshot,
} from './chartSnapshot.js';
import { BoundedTtlMap } from '../cache/boundedTtlMap.js';
import { ensureMultibyteFactsCoverWindow } from './multibytePathFacts.js';

type QueryFn = <T extends QueryResultRow = QueryResultRow>(
  text: string,
  params?: unknown[],
  signal?: AbortSignal,
) => Promise<{ rows: T[] }>;

type StatsRepositoryDeps = {
  networkFilters: (network?: string, observer?: string, opts?: { includePrivacy?: boolean }) => NetworkFilters;
  query: QueryFn;
  aggregateReadsEnabled?: boolean;
  aggregateShadowEnabled?: boolean;
  aggregateReadNetworks?: readonly string[];
  aggregateShadowNetworks?: readonly string[];
};

export type StatsRepository = ReturnType<typeof createStatsRepository>;

export type AggregateShadowRowComparison = {
  matched: boolean;
  maxAbsoluteDifference: number;
  reason?: 'keys' | 'count';
};

function normalizedDimensionKey(row: QueryResultRow): string {
  return JSON.stringify(Object.fromEntries(
    Object.entries(row)
      .filter(([key]) => key !== 'count')
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([key, value]) => {
        const timestamp = (key === 'hour' || key === 'day')
          ? Date.parse(String(value))
          : Number.NaN;
        return [
          key,
          Number.isFinite(timestamp)
            ? new Date(timestamp).toISOString()
            : (value instanceof Date ? value.toISOString() : String(value ?? '')),
        ];
      }),
  ));
}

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

export function bindChartSnapshot(
  text: string,
  params: unknown[],
  asOf: Date,
): { text: string; params: unknown[] } {
  if (!/\bNOW\(\)/i.test(text)) return { text, params };
  const snapshotParam = `$${params.length + 1}::timestamptz`;
  return {
    text: text.replace(/\bNOW\(\)/gi, snapshotParam),
    params: [...params, asOf.toISOString()],
  };
}

function networkSwitches(...values: Array<string | undefined>): Set<string> {
  return new Set(
    values
      .flatMap((raw) => String(raw ?? '').split(','))
      .map((network) => network.trim().toLowerCase())
      .filter((network) => network !== 'true' && network !== 'false')
      .filter(Boolean),
  );
}

/**
 * Shadow reads use one pinned cutoff, but a packet transaction that commits
 * between the aggregate and legacy snapshots can still create a tiny count
 * difference. Keys must match exactly; counts allow the documented maximum of
 * five packets or 0.1%, whichever is larger.
 */
export function compareAggregateShadowRows(
  aggregateRows: QueryResultRow[],
  legacyRows: QueryResultRow[],
  absoluteTolerance = 5,
  relativeTolerance = 0.001,
): AggregateShadowRowComparison {
  const aggregate = new Map(
    aggregateRows.map((row) => [normalizedDimensionKey(row), Number(row['count'])]),
  );
  const legacy = new Map(
    legacyRows.map((row) => [normalizedDimensionKey(row), Number(row['count'])]),
  );
  const aggregateKeys = [...aggregate.keys()].sort();
  const legacyKeys = [...legacy.keys()].sort();
  if (JSON.stringify(aggregateKeys) !== JSON.stringify(legacyKeys)) {
    return { matched: false, maxAbsoluteDifference: Number.POSITIVE_INFINITY, reason: 'keys' };
  }

  let maxAbsoluteDifference = 0;
  for (const key of aggregateKeys) {
    const aggregateCount = aggregate.get(key);
    const legacyCount = legacy.get(key);
    if (
      aggregateCount === undefined
      || legacyCount === undefined
      || !Number.isFinite(aggregateCount)
      || !Number.isFinite(legacyCount)
    ) {
      return { matched: false, maxAbsoluteDifference: Number.POSITIVE_INFINITY, reason: 'count' };
    }
    const difference = Math.abs(aggregateCount - legacyCount);
    maxAbsoluteDifference = Math.max(maxAbsoluteDifference, difference);
    const tolerance = Math.max(
      absoluteTolerance,
      Math.ceil(Math.max(Math.abs(aggregateCount), Math.abs(legacyCount)) * relativeTolerance),
    );
    if (difference > tolerance) {
      return { matched: false, maxAbsoluteDifference, reason: 'count' };
    }
  }
  return { matched: true, maxAbsoluteDifference };
}

export function createStatsRepository(deps: StatsRepositoryDeps) {
  const { networkFilters } = deps;
  const queryBudgetMs = settingInteger('STATS_QUERY_DURATION_BUDGET_MS', 60_000, 1_000, 600_000);
  const queryTimeoutMs = settingInteger('STATS_CHART_QUERY_TIMEOUT_MS', 120_000, 1_000, 300_000);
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

  const backfillBudgetMs = settingInteger('STATS_BACKFILL_DURATION_BUDGET_MS', 300_000, 60_000, 900_000);
  const backfillTimeoutMs = settingInteger('STATS_BACKFILL_QUERY_TIMEOUT_MS', 360_000, 120_000, 900_000);

  type BoundedQueryFn = <T extends QueryResultRow = QueryResultRow>(
    text: string,
    params?: unknown[],
    parentSignal?: AbortSignal,
    budgetMs?: number,
    timeoutMs?: number,
  ) => Promise<{ rows: T[] }>;

  const runBoundedQuery: BoundedQueryFn = async <T extends QueryResultRow = QueryResultRow>(
    text: string,
    params?: unknown[],
    parentSignal?: AbortSignal,
    budgetMs = queryBudgetMs,
    timeoutMs = queryTimeoutMs,
  ) => {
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
      const result = await deps.query<T>(text, params, controller.signal);
      const durationMs = Math.round(performance.now() - startedAt);
      const source = text.match(/\bFROM\s+([a-z_][a-z0-9_.]*)/i)?.[1] ?? 'unknown';
      if (durationMs > budgetMs || result.rows.length > maxResultRows) {
        console.error('[stats-query-budget] exceeded', {
          source,
          durationMs,
          durationBudgetMs: budgetMs,
          returnedRows: result.rows.length,
          returnedRowBudget: maxResultRows,
        });
        throw new Error('STATS_QUERY_BUDGET_EXCEEDED');
      }
      return result;
    } catch (error) {
      const durationMs = Math.round(performance.now() - startedAt);
      if (timeoutFired || durationMs > budgetMs) {
        const source = text.match(/\bFROM\s+([a-z_][a-z0-9_.]*)/i)?.[1] ?? 'unknown';
        console.error('[stats-query-budget] query failed after budget', {
          source,
          durationMs,
          durationBudgetMs: budgetMs,
          queryTimeoutMs: timeoutMs,
        });
      }
      throw error;
    } finally {
      clearTimeout(timeout);
      parentSignal?.removeEventListener('abort', abortFromParent);
      if (acquired) releaseQuerySlot();
    }
  };

  const query: QueryFn = (text, params, signal) => runBoundedQuery(text, params, signal);
  // Window backfills are bounded server-side but legitimately exceed the chart
  // budget (the 8-day multibyte fact rebuild is a one-shot after a visibility
  // generation change). Giving them the chart budget meant they never
  // completed, so every refresh retried and the whole chart snapshot failed.
  const backfillQuery: QueryFn = (text, params, signal) =>
    runBoundedQuery(text, params, signal, backfillBudgetMs, backfillTimeoutMs);
  const limitedQuery: QueryFn = query;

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

  async function fetchLiveObserverRegions(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer);
    return query<{ iata: string; active_observers: string; last_packet_at: string }>(`
      SELECT COALESCE(NULLIF(TRIM(UPPER(p.iata)), ''), 'UNK') AS iata,
             COUNT(DISTINCT COALESCE(a.canonical_node_id, UPPER(BTRIM(p.rx_node_id))))::text AS active_observers,
             MAX(p.time)::text AS last_packet_at
      FROM mesh.packets p
      LEFT JOIN core.node_identity_aliases a ON a.source_node_id = UPPER(BTRIM(p.rx_node_id))
      WHERE p.time > NOW() - INTERVAL '15 minutes' AND p.time <= NOW()
        AND p.rx_node_id ~ '^[0-9A-Fa-f]{64}$'
        ${filters.packetsAlias('p')}
      GROUP BY 1 ORDER BY 1`, filters.params);
  }

  async function fetchChannelTraffic(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer, { includePrivacy: false });
    return query<{ channel: string; count: string; total_count: string }>(`
      WITH decoded_group_packets AS (
        SELECT
          COALESCE(p.payload->>'_summary', '') AS summary,
          NULLIF(TRIM((regexp_match(COALESCE(p.payload->>'_summary', ''), '^\\[([^\\]]+)\\]'))[1]), '') AS parsed_channel
        FROM mesh.packets p
        WHERE p.time > NOW() - INTERVAL '24 hours'
          AND p.packet_type = 5
          ${filters.packetsAlias('p')}
      ),
      group_packets AS (
        SELECT
          COALESCE(
            CASE
              WHEN parsed_channel IS NOT NULL
                AND LOWER(parsed_channel) NOT IN ('encrypted', 'unknown')
                THEN parsed_channel
            END,
            CASE
              WHEN summary ILIKE '%encrypted%' THEN 'Encrypted'
              ELSE 'Unknown'
            END
          ) AS channel
        FROM decoded_group_packets
      ),
      channel_counts AS (
        SELECT channel, COUNT(*)::text AS count
        FROM group_packets
        GROUP BY channel
      )
      SELECT channel, count, SUM(count::bigint) OVER ()::text AS total_count
      FROM channel_counts
      ORDER BY count::bigint DESC, channel ASC
      LIMIT 12
    `, filters.params);
  }

  type AggregateChartParts = {
    packetsPerHour: QueryResultRow[];
    packetsPerDay: QueryResultRow[];
    packetTypes: QueryResultRow[];
    hopDistribution: QueryResultRow[];
    routeTypes: QueryResultRow[];
    transportCodes: QueryResultRow[];
  };

  // Compose already forwards these two settings. Preserve `true` as global
  // enablement while allowing a comma-separated per-network rollout.
  const readSwitch = String(process.env['STATS_AGGREGATE_READS_ENABLED'] ?? '').trim().toLowerCase();
  const shadowSwitch = String(process.env['STATS_AGGREGATE_SHADOW_ENABLED'] ?? '').trim().toLowerCase();
  const aggregateReadNetworks = new Set([
    ...networkSwitches(process.env['STATS_AGGREGATE_READ_NETWORKS'], readSwitch),
    ...(deps.aggregateReadNetworks ?? []).map((network) => network.trim().toLowerCase()).filter(Boolean),
  ]);
  const aggregateShadowNetworks = new Set([
    ...networkSwitches(process.env['STATS_AGGREGATE_SHADOW_NETWORKS'], shadowSwitch),
    ...(deps.aggregateShadowNetworks ?? []).map((network) => network.trim().toLowerCase()).filter(Boolean),
  ]);
  const aggregateReadsEnabledFor = (network: string | undefined): boolean => (
    deps.aggregateReadsEnabled
    ?? (readSwitch === 'true'
      || aggregateReadNetworks.has((network ?? 'public').trim().toLowerCase()))
  );
  const aggregateShadowEnabledFor = (network: string | undefined): boolean => (
    deps.aggregateShadowEnabled
    ?? (shadowSwitch === 'true'
      || aggregateShadowNetworks.has((network ?? 'public').trim().toLowerCase()))
  );
  const aggregateShadowInFlight = new Map<string, Promise<void>>();
  const aggregateShadowLastStartedAt = new Map<string, number>();
  const aggregateShadowMinimumIntervalMs = 5 * 60_000;

  function aggregateScope(network: string | undefined): {
    clause: string;
  } {
    if (network === 'ukmesh') {
      return { clause: 's.network = ANY($1)' };
    }
    if (network) {
      return { clause: 's.network = $1' };
    }
    return { clause: `s.network IS DISTINCT FROM 'test'` };
  }

  function chartWindowBounds(asOf: Date): {
    asOf: Date;
    start24h: Date;
    start7d: Date;
    fullStart24h: Date;
    fullStart7d: Date;
    fullEnd: Date;
  } {
    const hourMs = 60 * 60_000;
    const asOfMs = asOf.getTime();
    const start24h = new Date(asOfMs - 24 * hourMs);
    const start7d = new Date(asOfMs - 7 * 24 * hourMs);
    return {
      asOf,
      start24h,
      start7d,
      fullStart24h: new Date(Math.ceil(start24h.getTime() / hourMs) * hourMs),
      fullStart7d: new Date(Math.ceil(start7d.getTime() / hourMs) * hourMs),
      fullEnd: new Date(Math.floor(asOfMs / hourMs) * hourMs),
    };
  }

  // Aggregate chart reads take whole hours from packet_hourly_stats and only
  // the boundary fragments from mesh.packets, so an hour missing from the
  // rollup reads as zero rather than falling back.  A deployment that turns
  // reads on before running the backfill would therefore serve silently short
  // charts.  Check coverage first and use the legacy raw queries (slower, but
  // exact) whenever a whole hour is missing.
  // Rollup rows carry the privacy dimension the raw read path filters on, plus
  // the visibility generation they were accumulated under. A row is only
  // trustworthy when it is public, visibility-ok, at the current generation,
  // and no privacy rematerialisation is in flight (the raw predicate excludes
  // packets per node, which a pre-aggregated row cannot do; while a
  // rematerialisation is queued we serve raw instead).
  const AGGREGATE_ROLLUP_PRIVACY_SQL = `
           s.visibility_ok IS TRUE
           AND s.is_private IS NOT TRUE
           AND s.visibility_generation = (
             SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE
           )
           AND NOT EXISTS (
             SELECT 1 FROM ops.privacy_rematerialization_queue
              WHERE status IN ('pending', 'processing', 'failed')
           )`;

  const aggregateCoverageCache = new BoundedTtlMap<string, { complete: boolean; missingHours: number }>({
    name: 'stats-aggregate-coverage',
    maxEntries: 64,
    maxWeight: 64 * 1024,
    ttlMs: 5 * 60_000,
  });

  async function aggregateRollupCoverage(
    network: string | undefined,
    bounds: { fullStart7d: Date; fullEnd: Date },
    runQuery: QueryFn,
  ): Promise<{ complete: boolean; missingHours: number }> {
    const key = `${network ?? 'public'}|${bounds.fullEnd.toISOString()}`;
    const cached = aggregateCoverageCache.get(key);
    if (cached) return cached;
    const scope = aggregateScope(network);
    const filters = networkFilters(network, undefined);
    const firstParam = filters.params.length + 1;
    const secondParam = firstParam + 1;
    try {
      const result = await runQuery<{ expected_hours: string; missing_hours: string }>(
        `WITH expected AS (
           SELECT generate_series(
             $${firstParam}::timestamptz,
             $${secondParam}::timestamptz - INTERVAL '1 hour',
             INTERVAL '1 hour'
           ) AS hour
         ),
         present AS (
           SELECT DISTINCT s.hour
           FROM mesh.packet_hourly_stats s
           WHERE s.hour >= $${firstParam}::timestamptz
             AND s.hour < $${secondParam}::timestamptz
             AND ${scope.clause}
             AND ${AGGREGATE_ROLLUP_PRIVACY_SQL}
         )
         SELECT (SELECT COUNT(*)::text FROM expected) AS expected_hours,
                (SELECT COUNT(*)::text FROM expected e
                  WHERE NOT EXISTS (SELECT 1 FROM present p WHERE p.hour = e.hour)) AS missing_hours`,
        [...filters.params, bounds.fullStart7d.toISOString(), bounds.fullEnd.toISOString()],
      );
      const row = result.rows[0];
      const rawMissing = Number(row?.['missing_hours'] ?? 0);
      const missingHours = Number.isFinite(rawMissing) ? rawMissing : 0;
      const complete = missingHours <= 0;
      aggregateCoverageCache.set(key, { complete, missingHours });
      return { complete, missingHours };
    } catch (error) {
      // Fail closed: raw charts are slower, but they are never short.
      console.warn('[stats-aggregate-coverage] check failed; serving raw charts', {
        network: network ?? 'public',
        error: error instanceof Error ? error.message : String(error),
      });
      return { complete: false, missingHours: -1 };
    }
  }

  async function fetchAggregateChartParts(
    network: string | undefined,
    asOf: Date,
    signal?: AbortSignal,
  ): Promise<AggregateChartParts> {
    const scope = aggregateScope(network);
    const filters = networkFilters(network, undefined);
    const bounds = chartWindowBounds(asOf);
    const firstBoundParam = filters.params.length + 1;
    const asOfParam = `$${firstBoundParam}`;
    const start24hParam = `$${firstBoundParam + 1}`;
    const start7dParam = `$${firstBoundParam + 2}`;
    const fullStart24hParam = `$${firstBoundParam + 3}`;
    const fullStart7dParam = `$${firstBoundParam + 4}`;
    const fullEndParam = `$${firstBoundParam + 5}`;
    const result = await query<{
      packets_per_hour: QueryResultRow[];
      packets_per_day: QueryResultRow[];
      packet_types: QueryResultRow[];
      hop_distribution: QueryResultRow[];
      route_types: QueryResultRow[];
      transport_codes: QueryResultRow[];
    }>(
      `WITH rollup_24h AS (
         SELECT
           s.network, s.hour, s.packet_type, s.hop_count, s.route_type,
           s.transport_code, s.region_scope, s.packet_count
         FROM mesh.packet_hourly_stats s
         WHERE s.hour >= ${fullStart24hParam}::timestamptz
           AND s.hour < ${fullEndParam}::timestamptz
           AND ${scope.clause}
           AND ${AGGREGATE_ROLLUP_PRIVACY_SQL}
       ),
       raw_24h_packets AS MATERIALIZED (
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time > ${start24hParam}::timestamptz
           AND p.time < ${fullStart24hParam}::timestamptz
           ${filters.packetsAlias('p')}
         UNION ALL
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${fullEndParam}::timestamptz
           AND p.time <= ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       raw_24h AS (
         SELECT
           network,
           date_trunc('hour', time) AS hour,
           COALESCE(packet_type, -1) AS packet_type,
           COALESCE(hop_count, -1) AS hop_count,
           COALESCE(route_type, -1) AS route_type,
           COALESCE(NULLIF(TRIM(transport_codes), ''), '') AS transport_code,
           COALESCE(NULLIF(TRIM(region_scope), ''), '') AS region_scope,
           COUNT(*)::bigint AS packet_count
         FROM raw_24h_packets
         GROUP BY 1, 2, 3, 4, 5, 6, 7
       ),
       scoped_24h AS MATERIALIZED (
         SELECT * FROM rollup_24h
         UNION ALL
         SELECT * FROM raw_24h
       ),
       rollup_7d AS (
         SELECT
           s.network, s.hour, s.packet_type, s.hop_count, s.route_type,
           s.transport_code, s.region_scope, s.packet_count
         FROM mesh.packet_hourly_stats s
         WHERE s.hour >= ${fullStart7dParam}::timestamptz
           AND s.hour < ${fullEndParam}::timestamptz
           AND ${scope.clause}
           AND ${AGGREGATE_ROLLUP_PRIVACY_SQL}
       ),
       raw_7d_packets AS MATERIALIZED (
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time > ${start7dParam}::timestamptz
           AND p.time < ${fullStart7dParam}::timestamptz
           ${filters.packetsAlias('p')}
         UNION ALL
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${fullEndParam}::timestamptz
           AND p.time <= ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       raw_7d AS (
         SELECT
           network,
           date_trunc('hour', time) AS hour,
           COALESCE(packet_type, -1) AS packet_type,
           COALESCE(hop_count, -1) AS hop_count,
           COALESCE(route_type, -1) AS route_type,
           COALESCE(NULLIF(TRIM(transport_codes), ''), '') AS transport_code,
           COALESCE(NULLIF(TRIM(region_scope), ''), '') AS region_scope,
           COUNT(*)::bigint AS packet_count
         FROM raw_7d_packets
         GROUP BY 1, 2, 3, 4, 5, 6, 7
       ),
       scoped_7d AS MATERIALIZED (
         SELECT * FROM rollup_7d
         UNION ALL
         SELECT * FROM raw_7d
       ),
       hour_counts AS (
         SELECT hour, SUM(packet_count)::bigint AS count
           FROM scoped_24h
          GROUP BY hour
       ),
       hour_buckets AS (
         SELECT generate_series(
           date_trunc('hour', ${start24hParam}::timestamptz),
           ${fullEndParam}::timestamptz,
           INTERVAL '1 hour'
         ) AS hour
       ),
       day_counts AS (
         SELECT date_trunc('day', hour) AS day, SUM(packet_count)::bigint AS count
           FROM scoped_7d
          GROUP BY 1
       ),
       packet_types AS (
         SELECT NULLIF(packet_type, -1) AS packet_type,
                SUM(packet_count)::bigint AS count
           FROM scoped_24h
          GROUP BY packet_type
       ),
       hop_counts AS (
         SELECT hop_count AS hops, SUM(packet_count)::bigint AS count
           FROM scoped_7d
          WHERE hop_count >= 0
          GROUP BY hop_count
       ),
       route_counts AS (
         SELECT CASE WHEN route_type = -1 THEN 'Unknown' ELSE route_type::text END AS route_type,
                SUM(packet_count)::bigint AS count
           FROM scoped_24h
          GROUP BY route_type
       ),
       transport_counts AS (
         SELECT transport_code,
                NULLIF(region_scope, '') AS region_scope,
                SUM(packet_count)::bigint AS count
           FROM scoped_24h
          WHERE transport_code <> ''
          GROUP BY transport_code, region_scope
          ORDER BY count DESC, region_scope ASC, transport_code ASC
          LIMIT 12
       )
       SELECT
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hour', b.hour, 'count', COALESCE(h.count, 0)::text)
             ORDER BY b.hour
           )
             FROM hour_buckets b
             LEFT JOIN hour_counts h USING (hour)
         ), '[]'::jsonb) AS packets_per_hour,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('day', day, 'count', count::text)
             ORDER BY day
           ) FROM day_counts
         ), '[]'::jsonb) AS packets_per_day,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('packet_type', packet_type, 'count', count::text)
             ORDER BY count DESC
           ) FROM packet_types
         ), '[]'::jsonb) AS packet_types,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hops', hops, 'count', count::text)
             ORDER BY hops
           ) FROM hop_counts
         ), '[]'::jsonb) AS hop_distribution,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('route_type', route_type, 'count', count::text)
             ORDER BY count DESC, route_type
           ) FROM route_counts
         ), '[]'::jsonb) AS route_types,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object(
               'transport_code', transport_code,
               'region_scope', region_scope,
               'count', count::text
             )
             ORDER BY count DESC, region_scope, transport_code
           ) FROM transport_counts
         ), '[]'::jsonb) AS transport_codes`,
      [
        ...filters.params,
        bounds.asOf.toISOString(),
        bounds.start24h.toISOString(),
        bounds.start7d.toISOString(),
        bounds.fullStart24h.toISOString(),
        bounds.fullStart7d.toISOString(),
        bounds.fullEnd.toISOString(),
      ],
      signal,
    );
    const row = result.rows[0];
    return {
      packetsPerHour: row?.packets_per_hour ?? [],
      packetsPerDay: row?.packets_per_day ?? [],
      packetTypes: row?.packet_types ?? [],
      hopDistribution: row?.hop_distribution ?? [],
      routeTypes: row?.route_types ?? [],
      transportCodes: row?.transport_codes ?? [],
    };
  }

  async function fetchLegacyAggregateChartParts(
    network: string | undefined,
    asOf: Date,
  ): Promise<AggregateChartParts> {
    const filters = networkFilters(network, undefined);
    const bounds = chartWindowBounds(asOf);
    const firstBoundParam = filters.params.length + 1;
    const asOfParam = `$${firstBoundParam}`;
    const start24hParam = `$${firstBoundParam + 1}`;
    const start7dParam = `$${firstBoundParam + 2}`;
    const result = await query<{
      packets_per_hour: QueryResultRow[];
      packets_per_day: QueryResultRow[];
      packet_types: QueryResultRow[];
      hop_distribution: QueryResultRow[];
      route_types: QueryResultRow[];
      transport_codes: QueryResultRow[];
    }>(
      `WITH scoped AS MATERIALIZED (
         SELECT
           p.time,
           p.packet_type,
           p.hop_count,
           p.route_type,
           NULLIF(TRIM(p.transport_codes), '') AS transport_code,
           NULLIF(TRIM(p.region_scope), '') AS region_scope
         FROM mesh.packets p
         WHERE p.time > ${start7dParam}::timestamptz
           AND p.time <= ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       hour_counts AS (
         SELECT date_trunc('hour', s.time) AS hour, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time > ${start24hParam}::timestamptz
         GROUP BY 1
       ),
       hour_buckets AS (
         SELECT generate_series(
           date_trunc('hour', ${start24hParam}::timestamptz),
           date_trunc('hour', ${asOfParam}::timestamptz),
           INTERVAL '1 hour'
         ) AS hour
       ),
       day_counts AS (
         SELECT date_trunc('day', time) AS day, COUNT(*)::bigint AS count
         FROM scoped
         GROUP BY 1
       ),
       packet_types AS (
         SELECT s.packet_type, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time > ${start24hParam}::timestamptz
         GROUP BY s.packet_type
       ),
       hop_counts AS (
         SELECT hop_count AS hops, COUNT(*)::bigint AS count
         FROM scoped
         WHERE hop_count IS NOT NULL
         GROUP BY hop_count
       ),
       route_counts AS (
         SELECT COALESCE(s.route_type::text, 'Unknown') AS route_type,
                COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time > ${start24hParam}::timestamptz
         GROUP BY s.route_type
       ),
       transport_counts AS (
         SELECT s.transport_code, s.region_scope, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time > ${start24hParam}::timestamptz
           AND s.transport_code IS NOT NULL
         GROUP BY s.transport_code, s.region_scope
         ORDER BY count DESC, region_scope ASC, transport_code ASC
         LIMIT 12
       )
       SELECT
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hour', b.hour, 'count', COALESCE(h.count, 0)::text)
             ORDER BY b.hour
           )
           FROM hour_buckets b
           LEFT JOIN hour_counts h USING (hour)
         ), '[]'::jsonb) AS packets_per_hour,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('day', day, 'count', count::text)
             ORDER BY day
           ) FROM day_counts
         ), '[]'::jsonb) AS packets_per_day,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('packet_type', packet_type, 'count', count::text)
             ORDER BY count DESC
           ) FROM packet_types
         ), '[]'::jsonb) AS packet_types,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hops', hops, 'count', count::text)
             ORDER BY hops
           ) FROM hop_counts
         ), '[]'::jsonb) AS hop_distribution,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('route_type', route_type, 'count', count::text)
             ORDER BY count DESC, route_type
           ) FROM route_counts
         ), '[]'::jsonb) AS route_types,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object(
               'transport_code', transport_code,
               'region_scope', region_scope,
               'count', count::text
             )
             ORDER BY count DESC, region_scope, transport_code
           ) FROM transport_counts
         ), '[]'::jsonb) AS transport_codes`,
      [
        ...filters.params,
        bounds.asOf.toISOString(),
        bounds.start24h.toISOString(),
        bounds.start7d.toISOString(),
      ],
    );
    const row = result.rows[0];
    return {
      packetsPerHour: row?.packets_per_hour ?? [],
      packetsPerDay: row?.packets_per_day ?? [],
      packetTypes: row?.packet_types ?? [],
      hopDistribution: row?.hop_distribution ?? [],
      routeTypes: row?.route_types ?? [],
      transportCodes: row?.transport_codes ?? [],
    };
  }

  function reportAggregateShadow(
    network: string | undefined,
    aggregate: AggregateChartParts,
    legacy: AggregateChartParts,
  ): void {
    const comparisons = Object.fromEntries(
      (Object.keys(aggregate) as Array<keyof AggregateChartParts>)
        .map((key) => [key, compareAggregateShadowRows(aggregate[key], legacy[key])]),
    ) as Record<keyof AggregateChartParts, AggregateShadowRowComparison>;
    const mismatches = (Object.keys(comparisons) as Array<keyof AggregateChartParts>)
      .filter((key) => !comparisons[key].matched);
    const payload = {
      network: network ?? 'public',
      matched: mismatches.length === 0,
      mismatches,
      comparisons,
      tolerance: { absolutePackets: 5, relative: 0.001 },
    };
    if (mismatches.length > 0) console.warn('[stats-aggregate-shadow] mismatch', payload);
    else console.log('[stats-aggregate-shadow] match', payload);
  }

  function scheduleAggregateShadow(
    network: string | undefined,
    asOf: Date,
    aggregate: AggregateChartParts,
  ): void {
    const key = network ?? 'public';
    const lastStartedAt = aggregateShadowLastStartedAt.get(key) ?? 0;
    if (
      aggregateShadowInFlight.has(key)
      || Date.now() - lastStartedAt < aggregateShadowMinimumIntervalMs
    ) {
      return;
    }
    aggregateShadowLastStartedAt.set(key, Date.now());
    const comparison = fetchLegacyAggregateChartParts(network, asOf)
      .then((legacy) => reportAggregateShadow(network, aggregate, legacy))
      .catch((error: unknown) => {
        console.warn('[stats-aggregate-shadow] failed', {
          network: key,
          error: error instanceof Error ? error.message : String(error),
        });
      })
      .finally(() => {
        aggregateShadowInFlight.delete(key);
      });
    aggregateShadowInFlight.set(key, comparison);
  }

  async function fetchChartsData(
    network: string | undefined,
    observer: string | undefined,
    visibilityGeneration = 1,
  ) {
    const filters = networkFilters(network, observer);
    const aggregateAsOf = new Date();
    const chartAbort = new AbortController();
    const chartQuery: QueryFn = async <T extends QueryResultRow = QueryResultRow>(
      text: string,
      params: unknown[] = filters.params,
      signal: AbortSignal = chartAbort.signal,
    ) => {
      const snapshot = bindChartSnapshot(text, params, aggregateAsOf);
      try {
        return await limitedQuery<T>(snapshot.text, snapshot.params, signal);
      } catch (error) {
        if (!chartAbort.signal.aborted) chartAbort.abort(error);
        throw error;
      }
    };
    const chartBackfillQuery: QueryFn = async <T extends QueryResultRow = QueryResultRow>(
      text: string,
      params: unknown[] = filters.params,
      signal: AbortSignal = chartAbort.signal,
    ) => {
      const snapshot = bindChartSnapshot(text, params, aggregateAsOf);
      try {
        return await backfillQuery<T>(snapshot.text, snapshot.params, signal);
      } catch (error) {
        if (!chartAbort.signal.aborted) chartAbort.abort(error);
        throw error;
      }
    };
    // Shadow the repository query helper for this function so every raw chart
    // query, including observer summaries and fact readiness checks, shares one
    // bounded asOf timestamp.
    const query = chartQuery;
    const aggregateReadsEnabled = aggregateReadsEnabledFor(network);
    const aggregateShadowEnabled = aggregateShadowEnabledFor(network);
    const multibyteCutoffPlaceholder = `$${filters.params.length + 1}`;
    const multibyteGenerationPlaceholder = `$${filters.params.length + 2}`;
    const multibyteFactParams = [
      ...filters.params,
      aggregateAsOf.toISOString(),
      visibilityGeneration,
    ];
    const coverage = await ensureMultibyteFactsCoverWindow(chartBackfillQuery, {
      windowStart: new Date(aggregateAsOf.getTime() - (8 * 24 * 60 * 60 * 1_000)),
      cutoff: aggregateAsOf,
      visibilityGeneration,
    });
    if (coverage.backfilled) {
      console.log('[stats-multibyte-facts] bounded backfill complete', {
        cutoff: aggregateAsOf.toISOString(),
        visibilityGeneration,
        affectedRows: coverage.affectedRows,
      });
    }

    const fetchMultibyteFactSummary = () => query<{
      latest_multibyte_at: string | null;
      latest_multibyte_hash: string | null;
      multibyte_packets_24h: string;
      fully_decoded_multibyte_24h: string;
      latest_fully_decoded_at: string | null;
      latest_fully_decoded_hash: string | null;
      latest_fully_decoded_hops: string | null;
      latest_fully_decoded_path: string | null;
      latest_fully_decoded_nodes: Array<{ ord: number; node_id: string; name: string | null; lat: number | null; lon: number | null; last_seen: string | null; }> | null;
      longest_fully_decoded_at: string | null;
      longest_fully_decoded_hash: string | null;
      longest_fully_decoded_hops: string | null;
      longest_fully_decoded_path: string | null;
      longest_fully_decoded_nodes: Array<{ ord: number; node_id: string; name: string | null; lat: number | null; lon: number | null; last_seen: string | null; }> | null;
    }>(
      `WITH multibyte AS MATERIALIZED (
         SELECT f.*
         FROM mesh.multibyte_path_facts f
         WHERE f.observed_at > ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '24 hours'
           AND f.observed_at <= ${multibyteCutoffPlaceholder}::timestamptz
           AND f.visibility_generation = ${multibyteGenerationPlaceholder}::bigint
           ${filters.packetsAlias('f')}
       ),
       latest_fully_decoded AS (
         SELECT * FROM multibyte
         WHERE fully_decoded IS TRUE
         ORDER BY observed_at DESC, packet_hash DESC, observation_id DESC
         LIMIT 1
       ),
       longest_fully_decoded AS (
         SELECT * FROM multibyte
         WHERE fully_decoded IS TRUE
         ORDER BY decoded_hops DESC, observed_at DESC, packet_hash DESC, observation_id DESC
         LIMIT 1
       )
       SELECT
         (SELECT MAX(observed_at)::text FROM multibyte) AS latest_multibyte_at,
         (SELECT packet_hash FROM multibyte ORDER BY observed_at DESC, packet_hash DESC LIMIT 1) AS latest_multibyte_hash,
         (SELECT COUNT(*)::text FROM multibyte) AS multibyte_packets_24h,
         (SELECT COUNT(*)::text FROM multibyte WHERE fully_decoded IS TRUE) AS fully_decoded_multibyte_24h,
         (SELECT observed_at::text FROM latest_fully_decoded) AS latest_fully_decoded_at,
         (SELECT packet_hash FROM latest_fully_decoded) AS latest_fully_decoded_hash,
         (SELECT decoded_hops::text FROM latest_fully_decoded) AS latest_fully_decoded_hops,
         (SELECT decoded_path FROM latest_fully_decoded) AS latest_fully_decoded_path,
         (
           SELECT jsonb_agg(jsonb_build_object(
             'ord', decoded.ord,
             'node_id', decoded.node_id,
             'name', node.name,
             'lat', node.lat,
             'lon', node.lon,
             'last_seen', node.last_seen
           ) ORDER BY decoded.ord)
           FROM latest_fully_decoded latest
           CROSS JOIN LATERAL unnest(latest.decoded_node_ids)
             WITH ORDINALITY decoded(node_id, ord)
           LEFT JOIN core.node_identity_nodes node ON node.node_id = decoded.node_id
         ) AS latest_fully_decoded_nodes,
         (SELECT observed_at::text FROM longest_fully_decoded) AS longest_fully_decoded_at,
         (SELECT packet_hash FROM longest_fully_decoded) AS longest_fully_decoded_hash,
         (SELECT decoded_hops::text FROM longest_fully_decoded) AS longest_fully_decoded_hops,
         (SELECT decoded_path FROM longest_fully_decoded) AS longest_fully_decoded_path,
         (
           SELECT jsonb_agg(jsonb_build_object(
             'ord', decoded.ord,
             'node_id', decoded.node_id,
             'name', node.name,
             'lat', node.lat,
             'lon', node.lon,
             'last_seen', node.last_seen
           ) ORDER BY decoded.ord)
           FROM longest_fully_decoded longest
           CROSS JOIN LATERAL unnest(longest.decoded_node_ids)
             WITH ORDINALITY decoded(node_id, ord)
           LEFT JOIN core.node_identity_nodes node ON node.node_id = decoded.node_id
         ) AS longest_fully_decoded_nodes`,
      multibyteFactParams,
    );

    const fetchMultibyteFactTrend = () => query<{
      day: string;
      multibyte_count: string;
      fully_decoded_count: string;
    }>(
      `WITH buckets AS (
         SELECT generate_series(
           date_trunc('day', ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '7 days'),
           date_trunc('day', ${multibyteCutoffPlaceholder}::timestamptz),
           INTERVAL '1 day'
         ) AS day
       ), counts AS (
         SELECT time_bucket('1 day', f.observed_at) AS day,
                COUNT(*)::text AS multibyte_count,
                COUNT(*) FILTER (WHERE f.fully_decoded IS TRUE)::text AS fully_decoded_count
         FROM mesh.multibyte_path_facts f
         WHERE f.observed_at > ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '7 days'
           AND f.observed_at <= ${multibyteCutoffPlaceholder}::timestamptz
           AND f.visibility_generation = ${multibyteGenerationPlaceholder}::bigint
           ${filters.packetsAlias('f')}
         GROUP BY 1
       )
       SELECT b.day::text,
              COALESCE(MAX(c.multibyte_count), '0') AS multibyte_count,
              COALESCE(MAX(c.fully_decoded_count), '0') AS fully_decoded_count
       FROM buckets b
       LEFT JOIN counts c ON c.day = b.day
       GROUP BY b.day
       ORDER BY b.day`,
      multibyteFactParams,
    );
    const aggregateWanted = (aggregateReadsEnabled || aggregateShadowEnabled) && !observer;
    const aggregateCoverage = aggregateWanted
      ? await aggregateRollupCoverage(network, chartWindowBounds(aggregateAsOf), limitedQuery)
      : { complete: true, missingHours: 0 };
    if (aggregateWanted && !aggregateCoverage.complete) {
      console.warn('[stats-aggregate-coverage] rollups incomplete; serving raw charts', {
        network: network ?? 'public',
        missingHours: aggregateCoverage.missingHours,
      });
    }
    const aggregatePartsPromise = aggregateWanted && aggregateCoverage.complete
      ? fetchAggregateChartParts(network, aggregateAsOf, chartAbort.signal)
      : null;
    if (aggregatePartsPromise && aggregateReadsEnabled) {
      void aggregatePartsPromise.catch((error: unknown) => {
        if (!chartAbort.signal.aborted) chartAbort.abort(error);
      });
    }
    if (aggregatePartsPromise && aggregateShadowEnabled) {
      void aggregatePartsPromise
        .then((aggregate) => scheduleAggregateShadow(network, aggregateAsOf, aggregate))
        .catch((error: unknown) => {
          console.warn('[stats-aggregate-shadow] aggregate fetch failed', {
            network: network ?? 'public',
            error: error instanceof Error ? error.message : String(error),
          });
        });
    }
    const aggregateReadPartsPromise = aggregateReadsEnabled ? aggregatePartsPromise : null;
    const aggregateRows = (
      key: keyof AggregateChartParts,
      legacy: () => Promise<{ rows: QueryResultRow[] }>,
    ): Promise<{ rows: QueryResultRow[] }> => (
      aggregateReadPartsPromise
        ? aggregateReadPartsPromise.then((parts) => ({ rows: parts[key] }))
        : legacy()
    );

    const [
      phResult, pdResult, rhResult, rdResult,
      ptResult, hdResult, pcResult, sumResult,
      pathHashWidthsResult, multibyteSummaryResult, observerDiversityResult, signalSummaryResult,
      routeTypesResult, transportCodesResult, pathDecodeTrendResult,
    ] = await Promise.all([
      aggregateRows('packetsPerHour', () => query(`
        WITH buckets AS (
          SELECT generate_series(
            date_trunc('hour', NOW() - INTERVAL '24 hours'),
            date_trunc('hour', NOW()),
            INTERVAL '1 hour'
          ) AS bucket
        ),
        counts AS (
          SELECT time_bucket('1 hour', p.time) AS bucket, COUNT(*)::int AS count
          FROM mesh.packets p
          WHERE p.time > NOW() - INTERVAL '24 hours'
            ${filters.packetsAlias('p')}
          GROUP BY 1
        )
        SELECT b.bucket AS hour, COALESCE(c.count, 0) AS count
        FROM buckets b
        LEFT JOIN counts c ON c.bucket = b.bucket
        ORDER BY b.bucket
      `, filters.params)),
      aggregateRows('packetsPerDay', () => query(`
        SELECT time_bucket('1 day', time) AS day, COUNT(*) AS count
        FROM mesh.packets
        WHERE time > NOW() - INTERVAL '7 days' ${filters.packets}
        GROUP BY day ORDER BY day
      `, filters.params)),
      query(`
        WITH buckets AS (
          SELECT generate_series(
            date_trunc('hour', NOW() - INTERVAL '24 hours'),
            date_trunc('hour', NOW()),
            INTERVAL '1 hour'
          ) AS bucket
        ),
        counts AS (
          SELECT time_bucket('1 hour', p.time) AS bucket,
                 COUNT(DISTINCT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))))::int AS count
          FROM mesh.packets p
          LEFT JOIN core.node_identity_aliases src_alias
            ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
          WHERE p.time > NOW() - INTERVAL '24 hours'
            AND p.src_node_id IS NOT NULL
            ${filters.packetsAlias('p')}
          GROUP BY 1
        )
        SELECT b.bucket AS hour, COALESCE(c.count, 0) AS count
        FROM buckets b
        LEFT JOIN counts c ON c.bucket = b.bucket
        ORDER BY b.bucket
      `, filters.params),
      query(`
        SELECT time_bucket('1 day', p.time) AS day,
               COUNT(DISTINCT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id)))) AS count
        FROM mesh.packets p
        LEFT JOIN core.node_identity_aliases src_alias
          ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
        WHERE p.time > NOW() - INTERVAL '7 days' AND p.src_node_id IS NOT NULL ${filters.packetsAlias('p')}
        GROUP BY day ORDER BY day
      `, filters.params),
      aggregateRows('packetTypes', () => query(`
        SELECT packet_type, COUNT(*) AS count
        FROM mesh.packets
        WHERE time > NOW() - INTERVAL '24 hours' ${filters.packets}
        GROUP BY packet_type ORDER BY count DESC
      `, filters.params)),
      aggregateRows('hopDistribution', () => query(`
        SELECT hop_count AS hops, COUNT(*) AS count
        FROM mesh.packets
        WHERE time > NOW() - INTERVAL '7 days'
          AND hop_count IS NOT NULL
          ${filters.packets}
        GROUP BY hop_count ORDER BY hop_count
      `, filters.params)),
      query(`
        WITH prefix_counts AS (
          SELECT UPPER(h) AS prefix, COUNT(*)::int AS node_count
          FROM (
            SELECT p.path_hashes
            FROM mesh.packets p
            WHERE p.time > NOW() - INTERVAL '24 hours'
              AND COALESCE(array_length(p.path_hashes, 1), 0) > 0
              ${filters.packetsAlias('p')}
          ) p
          CROSS JOIN LATERAL unnest(p.path_hashes) AS h
          WHERE NULLIF(TRIM(h), '') IS NOT NULL
          GROUP BY 1
          HAVING COUNT(*) > 1
        )
        SELECT prefix, node_count AS repeats
        FROM prefix_counts
        ORDER BY node_count DESC, prefix ASC
        LIMIT 10
      `, filters.params),
      query(`
        SELECT
          (SELECT COUNT(*) FROM mesh.packets WHERE time > NOW() - INTERVAL '24 hours' ${filters.packets}) AS total_24h,
          (SELECT COUNT(*) FROM mesh.packets WHERE time > NOW() - INTERVAL '7 days' ${filters.packets}) AS total_7d,
          (SELECT COUNT(DISTINCT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))))
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases src_alias
               ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
            WHERE p.time > NOW() - INTERVAL '24 hours'
              AND p.src_node_id IS NOT NULL ${filters.packetsAlias('p')}) AS unique_radios_24h
      `, filters.params),
      query<{ hash_hex_len: string; hop_count: string }>(
        `SELECT length(h)::text AS hash_hex_len, COUNT(*)::text AS hop_count
         FROM (
           SELECT p.path_hashes
           FROM mesh.packets p
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND COALESCE(array_length(p.path_hashes, 1), 0) > 0
             ${filters.packetsAlias('p')}
         ) p
         CROSS JOIN LATERAL unnest(p.path_hashes) AS h
         GROUP BY 1`,
        filters.params,
      ),
      fetchMultibyteFactSummary(),
      query<{
        avg_observers: string | null;
        max_observers: string | null;
        total_packets: string;
        single_observer_packets: string;
      }>(
        `WITH per_packet AS (
           SELECT packet_hash,
                  COUNT(DISTINCT rx_node_id)::int AS observer_count
           FROM (
             SELECT p.packet_hash,
                    COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS rx_node_id
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases rx_alias
               ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND p.packet_hash IS NOT NULL
             AND p.rx_node_id IS NOT NULL
             ${filters.packetsAlias('p')}
           ) recent
           GROUP BY packet_hash
         )
         SELECT
           AVG(observer_count)::text AS avg_observers,
           MAX(observer_count)::text AS max_observers,
           COUNT(*)::text AS total_packets,
           COUNT(*) FILTER (WHERE observer_count = 1)::text AS single_observer_packets
         FROM per_packet`,
        filters.params,
      ),
      query<{
        avg_rssi: string | null;
        median_rssi: string | null;
        avg_snr: string | null;
        median_snr: string | null;
        rssi_samples: string;
        snr_samples: string;
      }>(
        `SELECT
           AVG(p.rssi)::text AS avg_rssi,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.rssi)::text AS median_rssi,
           AVG(p.snr)::text AS avg_snr,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.snr)::text AS median_snr,
           COUNT(p.rssi)::text AS rssi_samples,
           COUNT(p.snr)::text AS snr_samples
         FROM mesh.packets p
         WHERE p.time > NOW() - INTERVAL '24 hours'
           AND (p.rssi IS NOT NULL OR p.snr IS NOT NULL)
           ${filters.packetsAlias('p')}`,
        filters.params,
      ),
      aggregateRows('routeTypes', () => query<{ route_type: string; count: string }>(
        `SELECT COALESCE(p.route_type::text, 'Unknown') AS route_type, COUNT(*)::text AS count
         FROM mesh.packets p
         WHERE p.time > NOW() - INTERVAL '24 hours'
           ${filters.packetsAlias('p')}
         GROUP BY p.route_type
         ORDER BY COUNT(*) DESC, route_type ASC`,
        filters.params,
      )),
      aggregateRows('transportCodes', () => query<{ transport_code: string; region_scope: string | null; count: string }>(
        `SELECT
           NULLIF(TRIM(p.transport_codes), '') AS transport_code,
           NULLIF(TRIM(p.region_scope), '') AS region_scope,
           COUNT(*)::text AS count
                   FROM mesh.packets p
                   WHERE p.time > NOW() - INTERVAL '24 hours'
                     AND NULLIF(TRIM(p.transport_codes), '') IS NOT NULL
           ${filters.packetsAlias('p')}
         GROUP BY 1, 2
         ORDER BY COUNT(*) DESC, region_scope ASC, transport_code ASC
         LIMIT 12`,
        filters.params,
      )),
      fetchMultibyteFactTrend(),
    ]);

    const response = {
      phResult,
      pdResult,
      rhResult,
      rdResult,
      ptResult,
      hdResult,
      pcResult,
      sumResult,
      pathHashWidthsResult,
      multibyteSummaryResult,
      observerDiversityResult,
      signalSummaryResult,
      routeTypesResult,
      transportCodesResult,
      pathDecodeTrendResult,
    };
    return response;
  }

  async function fetchStatsSummary(network: string | undefined, observer: string | undefined) {
    const filters = networkFilters(network, observer);
    const longestHopResult = () => {
      if (observer) {
        return query(`SELECT hop_count AS count, packet_hash AS hash
             FROM mesh.packets
             WHERE hop_count IS NOT NULL
               AND time > NOW() - INTERVAL '30 days'
               ${filters.packets}
             ORDER BY hop_count DESC, time DESC
             LIMIT 1`, filters.params);
      }
      const params: unknown[] = [];
      let networkClause = `network IS DISTINCT FROM 'test'`;
      if (network === 'ukmesh') {
        params.push(UKMESH_NETWORKS);
        networkClause = 'network = ANY($1)';
      } else if (network) {
        params.push(network);
        networkClause = 'network = $1';
      }
      return query(`SELECT max_hop_count AS count, max_hop_hash AS hash
           FROM mesh.packet_daily_stats
           WHERE day >= CURRENT_DATE - 30
             AND max_hop_count IS NOT NULL
             AND ${networkClause}
           ORDER BY max_hop_count DESC, max_hop_seen_at DESC NULLS LAST
           LIMIT 1`, params);
    };

    const [mqttCount, packetCount, staleCount, mapNodeCount, totalNodeCount, longestHopCount, nodesDayCount, internationalCount] = await Promise.all([
      network != null
        ? query(`SELECT COUNT(DISTINCT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))) AS count
                 FROM mesh.packets p
                 LEFT JOIN core.node_identity_aliases rx_alias
                   ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
                 WHERE p.time > NOW() - INTERVAL '10 minutes'
                   AND p.rx_node_id IS NOT NULL
                   ${filters.packetsAlias('p')}`, filters.params)
        : query(`
          WITH test_active AS (
           SELECT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS rx_node_id
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases rx_alias
               ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
            WHERE p.rx_node_id IS NOT NULL AND p.rx_node_id <> ''
              AND p.time > NOW() - INTERVAL '7 days'
            GROUP BY COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
            HAVING MAX(p.time) = MAX(p.time) FILTER (WHERE p.network = 'test')
          )
          SELECT COUNT(DISTINCT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))) AS count
          FROM mesh.packets p
          LEFT JOIN core.node_identity_aliases rx_alias
            ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
          WHERE p.time > NOW() - INTERVAL '10 minutes'
            AND p.rx_node_id IS NOT NULL
            AND COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
                NOT IN (SELECT rx_node_id FROM test_active)
            ${filters.packetsAlias('p')}
        `, filters.params),
      query(`SELECT COUNT(*) AS count FROM mesh.packets
             WHERE time > NOW() - INTERVAL '24 hours'
               AND rx_node_id IS NOT NULL AND rx_node_id <> ''
               ${filters.packets}`, filters.params),
      query(`SELECT COUNT(*) AS count FROM core.node_identity_nodes nodes
             WHERE ${publicMapBasePredicate('nodes')}
               AND ${nodeEffectiveLastSeenSql('nodes')}
                     <= NOW() - INTERVAL '14 days'
               AND ${nodeEffectiveLastSeenSql('nodes')}
                     > NOW() - INTERVAL '28 days'
               ${filters.nodes}`, filters.params),
      query(`SELECT COUNT(*) AS count FROM core.node_identity_nodes nodes
             WHERE ${publicMapFreshPredicate('nodes')}
               ${filters.nodes}`, filters.params),
      query(`SELECT COUNT(*) AS count FROM core.node_identity_nodes nodes
             WHERE (name IS NULL OR name NOT LIKE '%🚫%')
               AND (role IS NULL OR role != 4)
               ${filters.nodes}`, filters.params),
      longestHopResult(),
      query(`SELECT COUNT(DISTINCT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id)))) AS count
             FROM mesh.packets p
             LEFT JOIN core.node_identity_aliases src_alias
               ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
             WHERE p.time > NOW() - INTERVAL '24 hours'
               AND p.src_node_id IS NOT NULL
               ${filters.packetsAlias('p')}`, filters.params),
      query(`WITH intl AS (
               SELECT lat, lon, last_seen, advert_count
               FROM core.node_identity_nodes nodes
               WHERE lat IS NOT NULL AND lon IS NOT NULL
                 AND lat != 0 AND lon != 0
                 AND last_seen > NOW() - INTERVAL '7 days'
                 AND (name IS NULL OR name NOT LIKE '%🚫%')
                 AND NOT (lat >= 49.8 AND lat <= 60.9 AND lon >= -8.7 AND lon <= 1.8)
                 AND (
                   (lat >= 50.75 AND lat <= 53.60 AND lon >= 3.35 AND lon <= 7.22) OR
                   (lat >= 49.50 AND lat <= 51.51 AND lon >= 2.54 AND lon <= 6.41) OR
                   (lat >= 47.27 AND lat <= 55.07 AND lon >= 5.87 AND lon <= 15.04) OR
                   (lat >= 54.56 AND lat <= 57.75 AND lon >= 8.07 AND lon <= 15.20) OR
                   (lat >= 51.44 AND lat <= 55.39 AND lon >= -10.48 AND lon <= -5.34) OR
                   (lat >= 41.33 AND lat <= 51.12 AND lon >= -5.14 AND lon <= 9.56)  OR
                   (lat >= 35.92 AND lat <= 43.79 AND lon >= -9.30 AND lon <= 4.29)  OR
                   (lat >= 36.62 AND lat <= 47.10 AND lon >= 6.61 AND lon <= 18.52)  OR
                   (lat >= 55.34 AND lat <= 69.06 AND lon >= 11.12 AND lon <= 24.17) OR
                   (lat >= 57.98 AND lat <= 71.19 AND lon >= 4.50 AND lon <= 31.10)  OR
                   (lat >= 59.81 AND lat <= 70.09 AND lon >= 19.09 AND lon <= 31.59) OR
                   (lat >= 46.37 AND lat <= 54.84 AND lon >= 14.12 AND lon <= 24.15)
                 )
                 ${filters.nodes}
             )
             SELECT
               COUNT(*) FILTER (WHERE last_seen > NOW() - INTERVAL '1 hour') AS count_connected,
               SUM(advert_count) AS total_adverts,
               MAX(last_seen)::text AS last_seen_at,
               (SELECT lat FROM intl ORDER BY last_seen DESC LIMIT 1) AS last_lat,
               (SELECT lon FROM intl ORDER BY last_seen DESC LIMIT 1) AS last_lon
             FROM intl`, filters.params),
    ]);

    return {
      mqttCount,
      packetCount,
      staleCount,
      mapNodeCount,
      totalNodeCount,
      longestHopCount,
      nodesDayCount,
      internationalCount,
    };
  }

  async function fetchObserverActivity(network: string | undefined) {
    const filters = networkFilters(network);
    return query<{ node_id: string; name: string | null; rx_24h: string; tx_24h: string; last_tx: string | null; last_rx: string | null }>(
      `WITH rx AS (
         SELECT COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id))) AS node_id,
                COUNT(p.packet_hash)::text AS rx_24h,
                MAX(p.time)::text AS last_rx
         FROM mesh.packets p
         LEFT JOIN core.node_identity_aliases rx_alias
           ON rx_alias.source_node_id = UPPER(BTRIM(p.rx_node_id))
         WHERE p.time > NOW() - INTERVAL '24 hours'
           AND p.rx_node_id IS NOT NULL
           ${filters.packetsAlias('p')}
         GROUP BY COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(p.rx_node_id)))
       ),
       prefix_map AS MATERIALIZED (
         -- 3-byte path-hash prefix -> canonical node id, so relay evidence
         -- (a repeater's prefix appearing in a packet's path_hashes) can be
         -- attributed to the node that forwarded the packet.
         SELECT LEFT(node_id, 6) AS prefix, node_id AS canonical_node_id
         FROM core.node_identity_nodes
         UNION
         SELECT LEFT(source_node_id, 6) AS prefix, canonical_node_id
         FROM core.node_identity_aliases
       ),
       tx AS (
         -- tx_24h = distinct packets the node transmitted in the last 24 hours:
         --   * packets it originated (alias-resolved src rows), and
         --   * packets it relayed (its 3-byte prefix present in path_hashes).
         -- Counting originations only showed "tx 0" for repeaters that relayed
         -- hundreds of packets/day but advertise rarely (2026-09-22 fix).
         SELECT node_id,
                COUNT(DISTINCT packet_hash)::text AS tx_24h,
                MAX(time)::text AS last_tx
         FROM (
           SELECT COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))) AS node_id,
                  p.packet_hash,
                  p.time
           FROM mesh.packets p
           LEFT JOIN core.node_identity_aliases src_alias
             ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND p.src_node_id IS NOT NULL
             ${filters.packetsAlias('p')}
           UNION ALL
           SELECT prefix_map.canonical_node_id AS node_id,
                  p.packet_hash,
                  p.time
           FROM mesh.packets p
           CROSS JOIN LATERAL unnest(p.path_hashes) AS path_element
           JOIN prefix_map ON prefix_map.prefix = path_element
           WHERE p.time > NOW() - INTERVAL '24 hours'
             AND p.path_hash_size_bytes >= 3
             AND p.path_hashes IS NOT NULL
             AND LENGTH(path_element) = 6
             ${filters.packetsAlias('p')}
         ) attributed
         GROUP BY node_id
       )
       SELECT
         n.node_id,
         n.name,
         rx.rx_24h,
         COALESCE(tx.tx_24h, '0') AS tx_24h,
         tx.last_tx,
         rx.last_rx
       FROM rx
       JOIN core.node_identity_nodes n ON n.node_id = rx.node_id
       LEFT JOIN tx ON tx.node_id = rx.node_id
       WHERE n.name IS NULL OR n.name NOT LIKE '%🚫%'
       ORDER BY rx.rx_24h::bigint DESC`,
      filters.params,
    );
  }

  return {
    loadChartSnapshot,
    saveChartSnapshot,
    fetchLiveObserverRegions,
    fetchChannelTraffic,
    fetchChartsData,
    fetchStatsSummary,
    fetchObserverActivity,
  };
}
