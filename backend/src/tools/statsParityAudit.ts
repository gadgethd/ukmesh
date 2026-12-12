/**
 * Compare complete hourly rollup intervals with authoritative packet reads.
 *
 *   npm run stats:parity-audit -- --hours 24 --network ukmesh --json
 *   npm run stats:parity-audit -- --hours 24 --network ukmesh --include-private
 */
import { closeDb, withTransaction } from '../db/runtime.js';
import { readHourlyRollupLayout } from '../db/hourlyRollup.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { pathToFileURL } from 'node:url';

type HourRow = { hour: string; count: string };

export type ParityHour = {
  hour: string;
  aggregate: number;
  legacy: number;
  difference: number;
  tolerance: number;
  ok: boolean;
};

export type ParityReport = {
  hours: ParityHour[];
  mismatched: number;
  toleranceAbsolute: number;
  toleranceRelative: number;
};

/** Documented shadow-parity tolerance: five packets or 0.1 %, whichever is larger. */
export function evaluateParityHours(
  aggregate: Map<string, number>,
  legacy: Map<string, number>,
  toleranceAbsolute = 5,
  toleranceRelative = 0.001,
): ParityReport {
  const hours = [...new Set([...aggregate.keys(), ...legacy.keys()])].sort();
  const rows: ParityHour[] = hours.map((hour) => {
    const aggregateCount = aggregate.get(hour) ?? 0;
    const legacyCount = legacy.get(hour) ?? 0;
    const difference = Math.abs(aggregateCount - legacyCount);
    const tolerance = Math.max(
      toleranceAbsolute,
      toleranceRelative * Math.max(aggregateCount, legacyCount),
    );
    return {
      hour,
      aggregate: aggregateCount,
      legacy: legacyCount,
      difference,
      tolerance,
      ok: difference <= tolerance,
    };
  });
  return {
    hours: rows,
    mismatched: rows.filter((row) => !row.ok).length,
    toleranceAbsolute,
    toleranceRelative,
  };
}

function argValue(flag: string): string | undefined {
  const index = process.argv.indexOf(flag);
  return index >= 0 ? process.argv[index + 1] : undefined;
}

function hourKey(value: string | Date): string {
  return new Date(value).toISOString().slice(0, 13);
}

async function main(): Promise<void> {
  const hours = Number(argValue('--hours') ?? 24);
  if (!Number.isSafeInteger(hours) || hours < 1 || hours > 192) {
    throw new Error('--hours must be an integer from 1 to 192');
  }
  const network = argValue('--network');
  const includePrivate = process.argv.includes('--include-private');
  const json = process.argv.includes('--json');

  const filters = networkFilters(network, undefined, { includePrivacy: !includePrivate });
  const end = new Date(Math.floor(Date.now() / 3_600_000) * 3_600_000);
  const start = new Date(end.getTime() - hours * 3_600_000);
  const params = [...filters.params, start.toISOString(), end.toISOString()];
  const startParam = `$${filters.params.length + 1}`;
  const endParam = `$${filters.params.length + 2}`;

  const timestamptz = (param: string) => `${param}::timestamptz`;

  const { report, layout, comparable } = await withTransaction(async query => {
    await query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const layout = await readHourlyRollupLayout(query);
    const privacyReady = includePrivate || (layout === 'privacy' && (await query<{ ready: boolean }>(`
      SELECT visibility.generation = materialized.visibility_generation AND NOT EXISTS (
        SELECT 1 FROM ops.privacy_rematerialization_queue WHERE status IN ('pending', 'processing', 'failed')
      ) AS ready
      FROM ops.public_visibility_state visibility
      JOIN ops.packet_visibility_materialization_state materialized USING (singleton)
      WHERE visibility.singleton
    `)).rows[0]?.ready === true);
    const legacy = await query<HourRow>(
      `SELECT date_trunc('hour', p.time) AS hour, COUNT(*)::text AS count
       FROM mesh.packets p
       WHERE p.time >= ${timestamptz(startParam)}
         AND p.time < ${timestamptz(endParam)}
         ${includePrivate ? filters.packets : filters.packetsAlias('p')}
       GROUP BY 1`,
      params,
    );
    const rollupScope = network
      ? (network === 'ukmesh' ? 's.network = ANY($1)' : 's.network = $1')
      : `s.network IS DISTINCT FROM 'test'`;
    const rollupPrivacy = !includePrivate && layout === 'privacy'
      ? `AND s.visibility_ok IS TRUE
         AND s.is_private IS NOT TRUE
         AND s.visibility_generation = (
           SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE
         )
         AND NOT EXISTS (
           SELECT 1 FROM ops.privacy_rematerialization_queue
            WHERE status IN ('pending', 'processing', 'failed')
         )`
      : '';
    const aggregate = await query<HourRow>(
      `SELECT s.hour AS hour, SUM(s.packet_count)::text AS count
       FROM mesh.packet_hourly_stats s
       WHERE s.hour >= ${timestamptz(startParam)}
         AND s.hour < ${timestamptz(endParam)}
         AND ${rollupScope}
         ${rollupPrivacy}
       GROUP BY 1`,
      params,
    );
    const toMap = (rows: HourRow[]) => new Map(rows.map(row => [hourKey(row.hour), Number(row.count)]));
    return { layout, comparable: privacyReady, report: evaluateParityHours(toMap(aggregate.rows), toMap(legacy.rows)) };
  });

  if (json) {
    console.log(JSON.stringify({
      scope: network ?? 'public',
      includePrivate,
      layout,
      comparable,
      windowStart: start.toISOString(),
      windowEnd: end.toISOString(),
      ...report,
    }, null, 2));
  } else {
    console.log(
      `stats parity: scope=${network ?? 'public'} privacy=${includePrivate ? 'included' : 'filtered'} `
      + `hours=${hours} mismatched=${report.mismatched}`,
    );
    for (const row of report.hours) {
      if (row.ok) continue;
      console.log(
        `  ${row.hour}: rollup=${row.aggregate} raw=${row.legacy} `
        + `diff=${row.difference} tolerance=${row.tolerance.toFixed(1)}`,
      );
    }
    if (!comparable) console.log(layout === 'legacy'
      ? '  the legacy key combines public and private traffic'
      : '  packet privacy materialization is pending');
    else if (report.mismatched === 0) console.log('  every hour within tolerance');
  }

  await closeDb();
  process.exitCode = !comparable || report.mismatched > 0 ? 1 : 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(async (error: unknown) => {
    console.error('[stats-parity-audit] failed', error instanceof Error ? error.message : error);
    await closeDb().catch(() => undefined);
    process.exitCode = 2;
  });
}
