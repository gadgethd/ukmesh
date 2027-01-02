import type { NetworkFilters } from '../platform/query/networkFilters.js';

/**
 * A seven-day rolling window touches at most eight UTC dates. Use the
 * generation-fenced daily totals only on whole days. The correlated count
 * runs solely for the remaining days, with the standard endpoint predicate.
 */
export function dailyPathTrendSql(network: string, filters: NetworkFilters) {
  if (!network || network === 'test' || filters.dailyPathNetwork !== network || filters.params.length !== 1) {
    throw new Error('daily path counts require a named public network without observer filters');
  }
  const member = network === 'ukmesh' ? 'key=ANY($1::text[])' : 'key=$1::text';
  return `WITH bounds AS (
      SELECT $2::timestamptz - interval '168 hours' AS since, $2::timestamptz AS until
    ), buckets AS (
      SELECT day,since,until FROM bounds
      CROSS JOIN LATERAL generate_series(date_trunc('day',since,'UTC'),
        date_trunc('day',until-interval '1 microsecond','UTC'), interval '24 hours') day
    ), totals AS MATERIALIZED (
      SELECT b.day, CASE WHEN saved.by_network IS NOT NULL THEN (
        SELECT ARRAY[coalesce(sum((value->>0)::bigint),0)::bigint,
                     coalesce(sum((value->>1)::bigint),0)::bigint]
        FROM jsonb_each(saved.by_network) WHERE ${member}
      ) ELSE (
        SELECT ARRAY[count(*),count(*) FILTER (WHERE f.fully_decoded IS TRUE)]
        FROM mesh.multibyte_path_facts f
        WHERE f.observed_at>=greatest(b.day,b.since)
          AND f.observed_at<least(b.day+interval '24 hours',b.until)
          AND f.visibility_generation=$3::bigint
          ${filters.packetsAlias('f')}
      ) END AS counts
      FROM buckets b LEFT JOIN analytics.visible_path_days saved
        ON saved.day=(b.day AT TIME ZONE 'UTC')::date AND saved.generation=$3::bigint
       AND b.day>=b.since AND b.day+interval '24 hours'<=b.until
    )
    SELECT day::text,counts[1]::text AS multibyte_count,counts[2]::text AS fully_decoded_count
    FROM totals ORDER BY totals.day`;
}

/** The original scoped query remains the reference for replay and partial projections. */
export function rawPathTrendSql(factSource: 'mesh.multibyte_path_facts' | 'projected', filters: NetworkFilters) {
  const multibyteCutoffPlaceholder = `$${filters.params.length + 1}`;
  const multibyteGenerationPlaceholder = `$${filters.params.length + 2}`;
  return `WITH buckets AS (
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
}
