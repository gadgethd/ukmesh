import type { QueryResultRow } from 'pg';
import type { createStatsQueryBudget, QueryFn, StatsRepositoryDeps } from './statsQueryBudget.js';
import { ensureMultibyteFactsCoverWindow, multibyteFactProjectionSql, multibyteFactsCoverWindow } from './multibytePathFacts.js';

type MultibyteChartSummaryRow = {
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
};

type MultibyteChartTrendRow = {
  day: string;
  multibyte_count: string;
  fully_decoded_count: string;
};

type MultibyteChartParts = {
  summary: MultibyteChartSummaryRow;
  trend: MultibyteChartTrendRow[];
};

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

/** Public chart responses require the packet visibility predicate on every count. */
export function createChartQueries(
  deps: Omit<StatsRepositoryDeps, 'query'>,
  budget: ReturnType<typeof createStatsQueryBudget>,
) {
  const { networkFilters } = deps;
  const { query, backfillQuery, chartLimits, backfillLimits, chartRows, runBoundedQuery, enforceQueryBudget } = budget;
  type AggregateChartParts = {
    packetsPerHour: QueryResultRow[];
    packetsPerDay: QueryResultRow[];
    packetTypes: QueryResultRow[];
    hopDistribution: QueryResultRow[];
    routeTypes: QueryResultRow[];
    transportCodes: QueryResultRow[];
  };

  type ChartCountRow = {
    packets_per_hour: QueryResultRow[];
    packets_per_day: QueryResultRow[];
    packet_types: QueryResultRow[];
    hop_distribution: QueryResultRow[];
    route_types: QueryResultRow[];
    transport_codes: QueryResultRow[];
  };

  function unpackChartCounts(row: ChartCountRow | undefined): AggregateChartParts {
    return {
      packetsPerHour: chartRows('packets_per_hour', row?.packets_per_hour),
      packetsPerDay: chartRows('packets_per_day', row?.packets_per_day),
      packetTypes: chartRows('packet_types', row?.packet_types),
      hopDistribution: chartRows('hop_distribution', row?.hop_distribution),
      routeTypes: chartRows('route_types', row?.route_types),
      transportCodes: chartRows('transport_codes', row?.transport_codes),
    };
  }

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

  // Every received observation belongs to exactly one half-open time window.
  // Rollup hours are already [hour, hour + 1h). Match them at both raw edges.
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
    const result = await query<ChartCountRow>(
      `WITH rollup_24h AS (
         SELECT
           s.network, s.hour, s.packet_type, s.hop_count, s.route_type,
           s.transport_code, s.region_scope, s.packet_count
         FROM mesh.packet_hourly_stats s
         WHERE s.hour >= ${fullStart24hParam}::timestamptz
           AND s.hour < ${fullEndParam}::timestamptz
           AND ${scope.clause}
       ),
       raw_24h_packets AS MATERIALIZED (
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${start24hParam}::timestamptz
           AND p.time < ${fullStart24hParam}::timestamptz
           ${filters.packetsAlias('p')}
         UNION ALL
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${fullEndParam}::timestamptz
           AND p.time < ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       raw_24h AS (
         SELECT
           network,
           date_trunc('hour', time, 'UTC') AS hour,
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
       ),
       raw_7d_packets AS MATERIALIZED (
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${start7dParam}::timestamptz
           AND p.time < ${fullStart7dParam}::timestamptz
           ${filters.packetsAlias('p')}
         UNION ALL
         SELECT
           p.time, p.network, p.packet_type, p.hop_count, p.route_type,
           p.transport_codes, p.region_scope
         FROM mesh.packets p
         WHERE p.time >= ${fullEndParam}::timestamptz
           AND p.time < ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       raw_7d AS (
         SELECT
           network,
           date_trunc('hour', time, 'UTC') AS hour,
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
           date_trunc('hour', ${start24hParam}::timestamptz, 'UTC'),
           date_trunc('hour', ${asOfParam}::timestamptz - INTERVAL '1 microsecond', 'UTC'),
           INTERVAL '1 hour'
         ) AS hour
       ),
       day_counts AS (
         SELECT date_trunc('day', hour, 'UTC') AS day, SUM(packet_count)::bigint AS count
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
    return unpackChartCounts(result.rows[0]);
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
    const result = await query<ChartCountRow>(
      `WITH scoped AS MATERIALIZED (
         SELECT
           p.time,
           p.packet_type,
           p.hop_count,
           p.route_type,
           NULLIF(TRIM(p.transport_codes), '') AS transport_code,
           NULLIF(TRIM(p.region_scope), '') AS region_scope
         FROM mesh.packets p
         WHERE p.time >= ${start7dParam}::timestamptz
           AND p.time < ${asOfParam}::timestamptz
           ${filters.packetsAlias('p')}
       ),
       hour_counts AS (
         SELECT date_trunc('hour', s.time, 'UTC') AS hour, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time >= ${start24hParam}::timestamptz
         GROUP BY 1
       ),
       hour_buckets AS (
         SELECT generate_series(
           date_trunc('hour', ${start24hParam}::timestamptz, 'UTC'),
           date_trunc('hour', ${asOfParam}::timestamptz - INTERVAL '1 microsecond', 'UTC'),
           INTERVAL '1 hour'
         ) AS hour
       ),
       day_counts AS (
         SELECT date_trunc('day', time, 'UTC') AS day, COUNT(*)::bigint AS count
         FROM scoped
         GROUP BY 1
       ),
       packet_types AS (
         SELECT s.packet_type, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time >= ${start24hParam}::timestamptz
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
         WHERE s.time >= ${start24hParam}::timestamptz
         GROUP BY s.route_type
       ),
       transport_counts AS (
         SELECT s.transport_code, s.region_scope, COUNT(*)::bigint AS count
         FROM scoped s
         WHERE s.time >= ${start24hParam}::timestamptz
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
    return unpackChartCounts(result.rows[0]);
  }

  // One 7-day scoped scan serves the six switchable legacy chart parts. The
  // per-part expressions, casts and orderings match the original individual
  // queries; downstream CTEs alias the materialized base as p so the window
  // and bucket semantics stay identical. Started lazily only when aggregate
  // reads are off (or observer-scoped), never alongside an aggregate read.
  async function fetchLegacyChartCounts(
    network: string | undefined,
    observer: string | undefined,
    queryFn: QueryFn,
  ): Promise<AggregateChartParts> {
    const filters = networkFilters(network, observer);
    const result = await queryFn<ChartCountRow>(
      `WITH scoped AS MATERIALIZED (
         SELECT p.time, p.packet_type, p.hop_count, p.route_type,
                NULLIF(TRIM(p.transport_codes), '') AS transport_code,
                NULLIF(TRIM(p.region_scope), '') AS region_scope
         FROM mesh.packets p
         WHERE p.time >= NOW() - INTERVAL '168 hours'
           AND p.time < NOW()
           ${filters.packetsAlias('p')}
       ),
       hour_counts AS (
         SELECT time_bucket('1 hour', p.time) AS bucket, COUNT(*)::int AS count
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
         GROUP BY 1
       ),
       hour_buckets AS (
         SELECT generate_series(
           date_trunc('hour', NOW() - INTERVAL '24 hours', 'UTC'),
           date_trunc('hour', NOW() - INTERVAL '1 microsecond', 'UTC'),
           INTERVAL '1 hour'
         ) AS bucket
       ),
       day_counts AS (
         SELECT time_bucket('1 day', p.time) AS day, COUNT(*) AS count
         FROM scoped p
         GROUP BY 1
       ),
       packet_types AS (
         SELECT p.packet_type, COUNT(*) AS count
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
         GROUP BY p.packet_type
       ),
       hop_counts AS (
         SELECT p.hop_count AS hops, COUNT(*) AS count
         FROM scoped p
         WHERE p.hop_count IS NOT NULL
         GROUP BY p.hop_count
       ),
       route_counts AS (
         SELECT COALESCE(p.route_type::text, 'Unknown') AS route_type, COUNT(*) AS count
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
         GROUP BY p.route_type
       ),
       transport_counts AS (
         SELECT p.transport_code, p.region_scope, COUNT(*) AS count
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
           AND p.transport_code IS NOT NULL
         GROUP BY p.transport_code, p.region_scope
         ORDER BY count DESC, region_scope ASC, transport_code ASC
         LIMIT 12
       )
       SELECT
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hour', b.bucket, 'count', COALESCE(h.count, 0))
             ORDER BY b.bucket
           )
           FROM hour_buckets b
           LEFT JOIN hour_counts h USING (bucket)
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
      filters.params,
    );
    return unpackChartCounts(result.rows[0]);
  }

  // Radio counts use the same cutoff as reception counts. Only known source
  // identities contribute here. Reception totals come from their own bins.
  async function fetchRadiosAndTotals(
    network: string | undefined,
    observer: string | undefined,
    queryFn: QueryFn,
  ): Promise<{
    unique_radios_24h: string;
    radios_per_hour: QueryResultRow[];
    radios_per_day: QueryResultRow[];
  }> {
    const filters = networkFilters(network, observer);
    const result = await queryFn<{
      unique_radios_24h: string;
      radios_per_hour: QueryResultRow[];
      radios_per_day: QueryResultRow[];
    }>(
      `WITH scoped AS MATERIALIZED (
         SELECT p.time,
                p.src_node_id,
                COALESCE(src_alias.canonical_node_id, UPPER(BTRIM(p.src_node_id))) AS src_id
         FROM mesh.packets p
         LEFT JOIN core.node_identity_aliases src_alias
           ON src_alias.source_node_id = UPPER(BTRIM(p.src_node_id))
         WHERE p.time >= NOW() - INTERVAL '168 hours'
           AND p.time < NOW()
           ${filters.packetsAlias('p')}
       ),
       hour_counts AS (
         SELECT time_bucket('1 hour', p.time) AS bucket,
                COUNT(DISTINCT p.src_id)::int AS count
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
           AND p.src_node_id IS NOT NULL
         GROUP BY 1
       ),
       hour_buckets AS (
         SELECT generate_series(
           date_trunc('hour', NOW() - INTERVAL '24 hours', 'UTC'),
           date_trunc('hour', NOW() - INTERVAL '1 microsecond', 'UTC'),
           INTERVAL '1 hour'
         ) AS bucket
       ),
       day_counts AS (
         SELECT time_bucket('1 day', p.time) AS day,
                COUNT(DISTINCT p.src_id) AS count
         FROM scoped p
         WHERE p.src_node_id IS NOT NULL
         GROUP BY 1
       )
       SELECT
         (SELECT COUNT(DISTINCT src_id)::text FROM scoped
           WHERE time >= NOW() - INTERVAL '24 hours' AND src_node_id IS NOT NULL) AS unique_radios_24h,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hour', b.bucket, 'count', COALESCE(h.count, 0))
             ORDER BY b.bucket
           )
           FROM hour_buckets b
           LEFT JOIN hour_counts h USING (bucket)
         ), '[]'::jsonb) AS radios_per_hour,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('day', day, 'count', count::text)
             ORDER BY day
           ) FROM day_counts
         ), '[]'::jsonb) AS radios_per_day`,
      filters.params,
    );
    const row = result.rows[0];
    return {
      unique_radios_24h: row?.unique_radios_24h ?? '0',
      radios_per_hour: chartRows('radios_per_hour', row?.radios_per_hour),
      radios_per_day: chartRows('radios_per_day', row?.radios_per_day),
    };
  }

  // Prefix collisions and hash-width distribution share one 24-hour unnest.
  // Collisions keep the original TRIM filter, HAVING and top-10 ordering;
  // widths keep counting every unnested element (including empty strings).
  async function fetchPathHashParts(
    network: string | undefined,
    observer: string | undefined,
    queryFn: QueryFn,
  ): Promise<{
    prefix_collisions: QueryResultRow[];
    hash_widths: QueryResultRow[];
  }> {
    const filters = networkFilters(network, observer);
    const result = await queryFn<{
      prefix_collisions: QueryResultRow[];
      hash_widths: QueryResultRow[];
    }>(
      `WITH hashes AS MATERIALIZED (
         SELECT h, COUNT(*) AS occurrences
         FROM (
           SELECT p.path_hashes
           FROM mesh.packets p
           WHERE p.time >= NOW() - INTERVAL '24 hours'
             AND p.time < NOW()
             AND COALESCE(array_length(p.path_hashes, 1), 0) > 0
             ${filters.packetsAlias('p')}
         ) p
         CROSS JOIN LATERAL unnest(p.path_hashes) AS h
         GROUP BY h
       ),
       prefix_counts AS (
         SELECT UPPER(h) AS prefix, SUM(occurrences)::int AS node_count
         FROM hashes
         WHERE NULLIF(TRIM(h), '') IS NOT NULL
         GROUP BY 1
         HAVING SUM(occurrences) > 1
       ),
       widths AS (
         SELECT length(h)::text AS hash_hex_len, SUM(occurrences)::text AS hop_count
         FROM hashes
         GROUP BY 1
       )
       SELECT
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('prefix', prefix, 'repeats', node_count)
             ORDER BY node_count DESC, prefix ASC
           )
           FROM (
             SELECT prefix, node_count
             FROM prefix_counts
             ORDER BY node_count DESC, prefix ASC
             LIMIT 10
           ) top_prefixes
         ), '[]'::jsonb) AS prefix_collisions,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('hash_hex_len', hash_hex_len, 'hop_count', hop_count)
           ) FROM widths
         ), '[]'::jsonb) AS hash_widths`,
      filters.params,
    );
    const row = result.rows[0];
    return {
      prefix_collisions: chartRows('prefix_collisions', row?.prefix_collisions),
      hash_widths: chartRows('hash_widths', row?.hash_widths),
    };
  }

  // Region summary/series, observer diversity and signal quality share one
  // 7-day scan. Resolve aliases once per distinct input and use the resulting
  // ordinal for receiver equality in the packet and region aggregates.
  // region_summary replicates fetchObserverRegionSummary's exact expressions,
  // ordering and text casts; the standalone function remains for other callers.
  async function fetchRegionReceptionParts(
    network: string | undefined,
    observer: string | undefined,
    queryFn: QueryFn,
  ): Promise<{
    region_summary: QueryResultRow[];
    region_series: QueryResultRow[];
    observer_diversity: QueryResultRow;
    signal_summary: QueryResultRow;
  }> {
    const filters = networkFilters(network, observer);
    const result = await queryFn<{
      region_summary: QueryResultRow[];
      region_series: QueryResultRow[];
      observer_diversity: QueryResultRow;
      signal_summary: QueryResultRow;
    }>(
      `WITH chart_observations AS MATERIALIZED (
         SELECT p.time, p.packet_hash, p.rx_node_id, p.rssi, p.snr,
                COALESCE(NULLIF(TRIM(UPPER(p.iata)), ''), 'UNK') AS iata
         FROM mesh.packets p
         WHERE p.time >= NOW() - INTERVAL '168 hours'
           AND p.time < NOW()
           ${filters.packetsAlias('p')}
       ),
       receivers AS MATERIALIZED (
         SELECT r.rx_node_id,
                r.rx_node_id ~ '^[0-9A-Fa-f]{64}$' AS valid_observer,
                DENSE_RANK() OVER (
                  ORDER BY COALESCE(rx_alias.canonical_node_id, UPPER(BTRIM(r.rx_node_id)))
                ) AS observer_id
         FROM (SELECT DISTINCT rx_node_id FROM chart_observations WHERE rx_node_id IS NOT NULL) r
         LEFT JOIN core.node_identity_aliases rx_alias
           ON rx_alias.source_node_id = UPPER(BTRIM(r.rx_node_id))
       ),
       scoped AS MATERIALIZED (
         SELECT p.time, p.packet_hash, p.iata, p.rssi, p.snr,
                r.valid_observer, r.observer_id AS rx_id
         FROM chart_observations p LEFT JOIN receivers r USING (rx_node_id)
       ),
       observations AS (
         SELECT iata, packet_hash, rx_id AS observer_id, time FROM scoped WHERE valid_observer
       ),
       region_activity AS (
         SELECT iata, packet_hash, observer_id, GROUPING(packet_hash) AS observer_group, MAX(time) AS last_seen
         FROM observations
         GROUP BY GROUPING SETS ((iata, packet_hash), (iata, observer_id))
       ),
       region_summary AS (
         SELECT
           iata,
           COUNT(packet_hash) FILTER (WHERE observer_group = 0 AND last_seen >= NOW() - INTERVAL '24 hours') AS packets_24h,
           COUNT(packet_hash) FILTER (WHERE observer_group = 0) AS packets_7d,
           COUNT(observer_id) FILTER (WHERE observer_group = 1 AND last_seen > NOW() - INTERVAL '1 minute') AS active_observers,
           COUNT(observer_id) FILTER (WHERE observer_group = 1) AS observers,
           MAX(last_seen)::text AS last_packet_at
         FROM region_activity
         GROUP BY iata
       ),
       region_series AS (
         SELECT iata, time_bucket('1 day', time) AS day, COUNT(DISTINCT packet_hash) AS count
         FROM observations
         GROUP BY 1, 2
       ),
       per_packet AS (
         SELECT packet_hash, COUNT(DISTINCT rx_id)::int AS observer_count
         FROM scoped
         WHERE time >= NOW() - INTERVAL '24 hours'
           AND packet_hash IS NOT NULL
           AND rx_id IS NOT NULL
         GROUP BY packet_hash
       ),
       diversity AS (
         SELECT
           AVG(observer_count)::text AS avg_observers,
           MAX(observer_count)::text AS max_observers,
           COUNT(*)::text AS total_packets,
           COUNT(*) FILTER (WHERE observer_count = 1)::text AS single_observer_packets
         FROM per_packet
       ),
       signal AS (
         SELECT
           AVG(p.rssi)::text AS avg_rssi,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.rssi)::text AS median_rssi,
           AVG(p.snr)::text AS avg_snr,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY p.snr)::text AS median_snr,
           COUNT(p.rssi)::text AS rssi_samples,
           COUNT(p.snr)::text AS snr_samples
         FROM scoped p
         WHERE p.time >= NOW() - INTERVAL '24 hours'
           AND (p.rssi IS NOT NULL OR p.snr IS NOT NULL)
       )
       SELECT
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object(
               'iata', iata,
               'packets_24h', packets_24h::text,
               'packets_7d', packets_7d::text,
               'active_observers', active_observers::text,
               'observers', observers::text,
               'last_packet_at', last_packet_at
             )
             ORDER BY packets_7d DESC, iata ASC
           ) FROM region_summary
         ), '[]'::jsonb) AS region_summary,
         COALESCE((
           SELECT jsonb_agg(
             jsonb_build_object('iata', iata, 'day', day, 'count', count::text)
             ORDER BY iata ASC, day ASC
           ) FROM region_series
         ), '[]'::jsonb) AS region_series,
         (SELECT jsonb_build_object(
           'avg_observers', avg_observers,
           'max_observers', max_observers,
           'total_packets', total_packets,
           'single_observer_packets', single_observer_packets
         ) FROM diversity) AS observer_diversity,
         (SELECT jsonb_build_object(
           'avg_rssi', avg_rssi,
           'median_rssi', median_rssi,
           'avg_snr', avg_snr,
           'median_snr', median_snr,
           'rssi_samples', rssi_samples,
           'snr_samples', snr_samples
         ) FROM signal) AS signal_summary`,
      filters.params,
    );
    const row = result.rows[0];
    return {
      region_summary: chartRows('region_summary', row?.region_summary),
      region_series: chartRows('region_series', row?.region_series),
      observer_diversity: row?.observer_diversity ?? {},
      signal_summary: row?.signal_summary ?? {},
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
    const snapshotQuery = (execute: QueryFn): QueryFn => async <T extends QueryResultRow = QueryResultRow>(
      text: string,
      params: unknown[] = filters.params,
      signal: AbortSignal = chartAbort.signal,
    ) => {
      const snapshot = bindChartSnapshot(text, params, aggregateAsOf);
      try {
        return await execute<T>(snapshot.text, snapshot.params, signal);
      } catch (error) {
        if (!chartAbort.signal.aborted) chartAbort.abort(error);
        throw error;
      }
    };
    const chartQuery = snapshotQuery(query);
    const aggregateReadsEnabled = aggregateReadsEnabledFor(network);
    const aggregateShadowEnabled = aggregateShadowEnabledFor(network);
    const multibyteCutoffPlaceholder = `$${filters.params.length + 1}`;
    const multibyteGenerationPlaceholder = `$${filters.params.length + 2}`;
    const multibyteFactParams = [
      ...filters.params,
      aggregateAsOf.toISOString(),
      visibilityGeneration,
    ];
    const boundedBackfill = snapshotQuery(backfillQuery);
    const multibyteSummarySql = (factSource: 'mesh.multibyte_path_facts' | 'projected') => `WITH multibyte AS MATERIALIZED (
         SELECT f.observation_id, f.packet_hash, f.observed_at, f.fully_decoded, f.decoded_hops
         FROM ${factSource} f
         WHERE f.observed_at >= ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '24 hours'
           AND f.observed_at < ${multibyteCutoffPlaceholder}::timestamptz
           AND f.visibility_generation = ${multibyteGenerationPlaceholder}::bigint
           ${filters.packetsAlias('f')}
       ),
       latest_observation AS (
         SELECT packet_hash, observed_at FROM multibyte
         ORDER BY observed_at DESC, packet_hash DESC LIMIT 1
       ),
       latest_fully_decoded AS (
         SELECT f.observed_at, f.packet_hash, f.decoded_hops, f.decoded_path, f.decoded_node_ids
         FROM (SELECT observation_id FROM multibyte WHERE fully_decoded IS TRUE
               ORDER BY observed_at DESC, packet_hash DESC, observation_id DESC LIMIT 1) winner
         JOIN ${factSource} f USING (observation_id)
       ),
       longest_fully_decoded AS (
         SELECT f.observed_at, f.packet_hash, f.decoded_hops, f.decoded_path, f.decoded_node_ids
         FROM (SELECT observation_id FROM multibyte WHERE fully_decoded IS TRUE
               ORDER BY decoded_hops DESC, observed_at DESC, packet_hash DESC, observation_id DESC LIMIT 1) winner
         JOIN ${factSource} f USING (observation_id)
       ),
       counts AS (
         SELECT COUNT(*)::text AS total,
                (COUNT(*) FILTER (WHERE fully_decoded IS TRUE))::text AS decoded
         FROM multibyte
       )
       SELECT
         (SELECT observed_at::text FROM latest_observation) AS latest_multibyte_at,
         (SELECT packet_hash FROM latest_observation) AS latest_multibyte_hash,
         counts.total AS multibyte_packets_24h,
         counts.decoded AS fully_decoded_multibyte_24h,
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
         ) AS longest_fully_decoded_nodes
       FROM counts`;

    const multibyteTrendSql = (factSource: 'mesh.multibyte_path_facts' | 'projected') => `WITH buckets AS (
         SELECT generate_series(
           date_trunc('day', ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '168 hours', 'UTC'),
           date_trunc('day', ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '1 microsecond', 'UTC'),
           INTERVAL '24 hours'
         ) AS day
       ), counts AS (
         SELECT time_bucket('1 day', f.observed_at) AS day,
                COUNT(*)::text AS multibyte_count,
                COUNT(*) FILTER (WHERE f.fully_decoded IS TRUE)::text AS fully_decoded_count
         FROM ${factSource} f
         WHERE f.observed_at >= ${multibyteCutoffPlaceholder}::timestamptz - INTERVAL '168 hours'
           AND f.observed_at < ${multibyteCutoffPlaceholder}::timestamptz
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
       ORDER BY b.day`;

    const factsWindow = {
      windowStart: new Date(aggregateAsOf.getTime() - (8 * 24 * 60 * 60 * 1_000)),
      cutoff: aggregateAsOf,
      visibilityGeneration,
    };
    let projected: MultibyteChartParts | undefined;
    const canProject = deps.backfillQuery !== undefined && !observer;
    const factsReady = canProject && await multibyteFactsCoverWindow(boundedBackfill, factsWindow);
    if (canProject && !factsReady) {
      // Compute the same current-generation projection before publishing the
      // chart. Rewriting the durable facts can block a cold chart read on WAL.
      const request = bindChartSnapshot(
        `${multibyteFactProjectionSql(filters.params.length)},
        chart_summary AS (${multibyteSummarySql('projected')}),
        chart_trend AS (${multibyteTrendSql('projected')})
        SELECT (SELECT eligible FROM projection_budget) AS eligible,
               (SELECT to_jsonb(summary) FROM chart_summary summary) AS summary,
               (SELECT jsonb_agg(to_jsonb(trend) ORDER BY trend.day) FROM chart_trend trend) AS trend`,
        multibyteFactParams,
        aggregateAsOf,
      );
      try {
        const result = await runBoundedQuery<MultibyteChartParts & { eligible: boolean }>(
          chartLimits, request.text, request.params, chartAbort.signal, deps.backfillQuery,
        );
        if (result.rows[0]?.eligible) projected = result.rows[0];
      } catch (error) {
        // A server-side resource limit leaves the paged rebuild available.
        if ((error as { code?: string }).code !== '53400') throw error;
      }
    }
    if (!factsReady && !projected) {
      const rebuildStart = performance.now();
      const rebuildTimeout = setTimeout(() => {
        chartAbort.abort(new Error(`STATS_QUERY_TIMEOUT_${backfillLimits.timeoutMs}MS`));
      }, backfillLimits.timeoutMs);
      const coverage = await ensureMultibyteFactsCoverWindow(async (text, params) => {
        enforceQueryBudget('multibyte fact rebuild', 0, performance.now() - rebuildStart, backfillLimits.durationBudgetMs);
        return boundedBackfill(text, params);
      }, factsWindow).finally(() => clearTimeout(rebuildTimeout));
      if (coverage.backfilled) {
        console.log('[stats-multibyte-facts] bounded backfill complete', {
          cutoff: aggregateAsOf.toISOString(),
          visibilityGeneration,
          affectedRows: coverage.affectedRows,
        });
      }
    }

    const fetchMultibyteFactSummary = () => projected
      ? Promise.resolve({ rows: [projected.summary] })
      : chartQuery<MultibyteChartSummaryRow>(multibyteSummarySql('mesh.multibyte_path_facts'), multibyteFactParams);
    const fetchMultibyteFactTrend = () => projected
      ? Promise.resolve({ rows: projected.trend })
      : chartQuery<MultibyteChartTrendRow>(multibyteTrendSql('mesh.multibyte_path_facts'), multibyteFactParams);
    const aggregatePartsPromise = (aggregateReadsEnabled || aggregateShadowEnabled) && !observer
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
    // The six switchable parts share one lazy legacy scan: it starts only when
    // a legacy fallback is actually invoked, so aggregate reads never pay for it.
    let legacyCountsPromise: Promise<AggregateChartParts> | null = null;
    const legacyCounts = (): Promise<AggregateChartParts> => {
      if (!legacyCountsPromise) {
        legacyCountsPromise = fetchLegacyChartCounts(network, observer, chartQuery);
      }
      return legacyCountsPromise;
    };
    const aggregateRows = (
      key: keyof AggregateChartParts,
      legacy: () => Promise<{ rows: QueryResultRow[] }>,
    ): Promise<{ rows: QueryResultRow[] }> => (
      aggregateReadPartsPromise
        ? aggregateReadPartsPromise.then((parts) => ({ rows: parts[key] }))
        : legacy()
    );
    const countsRows = (key: keyof AggregateChartParts): Promise<{ rows: QueryResultRow[] }> =>
      aggregateRows(key, () => legacyCounts().then((parts) => ({ rows: parts[key] })));
    // Same-snapshot scans consolidated: radios+totals, the path-hash unnest and
    // the region/reception parts each scan once and fan out to their slots.
    const radiosTotalsPromise = fetchRadiosAndTotals(network, observer, chartQuery);
    const pathHashPartsPromise = fetchPathHashParts(network, observer, chartQuery);
    const regionReceptionPromise = fetchRegionReceptionParts(network, observer, chartQuery);

    const chartParts = [
      countsRows('packetsPerHour'),
      countsRows('packetsPerDay'),
      radiosTotalsPromise.then((parts) => ({ rows: parts.radios_per_hour })),
      radiosTotalsPromise.then((parts) => ({ rows: parts.radios_per_day })),
      countsRows('packetTypes'),
      countsRows('hopDistribution'),
      pathHashPartsPromise.then((parts) => ({ rows: parts.prefix_collisions })),
      radiosTotalsPromise.then((parts) => ({
        rows: [{
          unique_radios_24h: parts.unique_radios_24h,
        }],
      })),
      regionReceptionPromise.then((parts) => ({ rows: parts.region_summary })),
      regionReceptionPromise.then((parts) => ({ rows: parts.region_series })),
      pathHashPartsPromise.then((parts) => ({ rows: parts.hash_widths })),
      fetchMultibyteFactSummary(),
      regionReceptionPromise.then((parts) => ({ rows: [parts.observer_diversity] })),
      regionReceptionPromise.then((parts) => ({ rows: [parts.signal_summary] })),
      countsRows('routeTypes'),
      countsRows('transportCodes'),
      fetchMultibyteFactTrend(),
    ] as const;
    const [
      phResult, pdResult, rhResult, rdResult,
      ptResult, hdResult, pcResult, sumResult, orSummaryResult, orSeriesResult,
      pathHashWidthsResult, multibyteSummaryResult, observerDiversityResult, signalSummaryResult,
      routeTypesResult, transportCodesResult, pathDecodeTrendResult,
    ] = await Promise.all(chartParts).catch(async (error: unknown) => {
      if (!chartAbort.signal.aborted) chartAbort.abort(error);
      await Promise.allSettled([...chartParts, aggregatePartsPromise]);
      throw error;
    });

    const response = {
      windowEnd: aggregateAsOf.toISOString(),
      phResult,
      pdResult,
      rhResult,
      rdResult,
      ptResult,
      hdResult,
      pcResult,
      sumResult,
      orSummaryResult,
      orSeriesResult,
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

  return { fetchChartsData };
}
