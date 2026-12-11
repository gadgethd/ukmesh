/**
 * Compare the hourly statistics rollup with the raw packet history that the
 * legacy chart queries read.
 *
 * The point is to answer one question before `STATS_AGGREGATE_READS_ENABLED` is
 * turned on for a scope: do the aggregate chart numbers actually equal the ones
 * the site serves today? Coverage is not enough — the rollup can be complete and
 * still disagree, because the ingest path writes rollup rows without the
 * `publicPacketPrivacySql` predicate every raw chart query applies.
 *
 *   npm run stats:parity-audit -- --hours 24
 *   npm run stats:parity-audit -- --hours 48 --network ukmesh --json
 *   npm run stats:parity-audit -- --hours 24 --include-private
 *
 * `--include-private` compares rollup rows against *unfiltered* raw counts. That
 * isolates the rollup's own arithmetic from the privacy dimension, so a clean
 * run there with a dirty public run means exactly one thing: the rollup needs a
 * privacy column.
 *
 * Exits 1 on any hour outside the documented tolerance (five packets or 0.1 %).
 */
import { pool, query } from '../db/index.js';
import { networkFilters } from '../api/utils/networkFilters.js';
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
  const hours = Math.min(Math.max(Number(argValue('--hours') ?? 24), 1), 24 * 8);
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

  const legacy = await query<HourRow>(
    `SELECT date_trunc('hour', p.time) AS hour, COUNT(*)::text AS count
     FROM mesh.packets p
     WHERE p.time >= ${timestamptz(startParam)}
       AND p.time < ${timestamptz(endParam)}
       ${filters.packetsAlias('p')}
     GROUP BY 1`,
    params,
  );

  // Mirror aggregateScope(): `ukmesh` is a profile covering several networks.
  const rollupScope = network
    ? (network === 'ukmesh' ? 's.network = ANY($1)' : 's.network = $1')
    : `s.network IS DISTINCT FROM 'test'`;
  // Same predicate the aggregate read path applies. Comparing an unfiltered
  // rollup against filtered raw is the comparison that hid the 85 % over-count
  // for three days, so "include private" has to be asked for explicitly.
  const rollupPrivacy = includePrivate
    ? ''
    : `AND s.visibility_ok IS TRUE
       AND s.is_private IS NOT TRUE
       AND s.visibility_generation = (
         SELECT generation FROM ops.public_visibility_state WHERE singleton = TRUE
       )
       AND NOT EXISTS (
         SELECT 1 FROM ops.privacy_rematerialization_queue
          WHERE status IN ('pending', 'processing', 'failed')
       )`;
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

  const toMap = (rows: HourRow[]) => new Map(rows.map((row) => [hourKey(row['hour']), Number(row['count'])]));
  const report = evaluateParityHours(toMap(aggregate.rows), toMap(legacy.rows));

  if (json) {
    console.log(JSON.stringify({
      scope: network ?? 'public',
      includePrivate,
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
    if (report.mismatched === 0) console.log('  every hour within tolerance');
  }

  await pool.end();
  process.exitCode = report.mismatched > 0 ? 1 : 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(async (error: unknown) => {
    console.error('[stats-parity-audit] failed', error instanceof Error ? error.message : error);
    await pool.end().catch(() => undefined);
    process.exitCode = 2;
  });
}
