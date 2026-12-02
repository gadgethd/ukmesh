import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

test('observer-region backfill applies authoritative packet privacy to both source queries', () => {
  const source = readFileSync(
    new URL('./backfillStatsRollups.ts', import.meta.url),
    'utf8',
  );
  const regionBackfill = source.slice(
    source.indexOf('async function backfillObserverRegionRollups'),
    source.indexOf('async function main'),
  );
  assert.notEqual(regionBackfill, '');
  assert.equal(
    regionBackfill.match(/AND \$\{PUBLIC_PACKET_PRIVACY_SQL\}/g)?.length,
    2,
  );
  assert.equal(
    regionBackfill.match(
      /COALESCE\(NULLIF\(p\.topic_prefix, ''\), split_part\(p\.topic, '\/', 1\)\) <> 'meshcore-test'/g,
    )?.length,
    2,
  );
});

test('cutover reconciliation closes the completed-checkpoint gap in bounded locked slices', () => {
  const source = readFileSync(
    new URL('./backfillStatsRollups.ts', import.meta.url),
    'utf8',
  );
  const cutover = source.slice(
    source.indexOf('const MAX_CUTOVER_GAP_HOURS'),
    source.indexOf('/**\n * Reconstruct small stats rollups'),
  );
  assert.match(cutover, /MAX_CUTOVER_GAP_HOURS = 48/);
  assert.match(cutover, /ops.maintenance_backfill_checkpoints/);
  assert.match(cutover, /completed_at IS NOT NULL/);
  assert.match(cutover, /while \(cursor < windowEnd\)/);
  assert.match(cutover, /LOCK TABLE (?:mesh\.)?packet_hourly_stats IN SHARE ROW EXCLUSIVE MODE/);
  assert.match(cutover, /HOURLY_ROLLUP_INSERT_SQL/);
  // The hour-slice SQL now lives in one shared constant so the historical
  // backfill, the cutover catch-up and the privacy rebuild cannot drift apart.
  const rollupSql = source.slice(
    source.indexOf('const HOURLY_ROLLUP_INSERT_SQL'),
    source.indexOf('function argValue'),
  );
  assert.match(rollupSql, /p\.time >= \$1::timestamptz/);
  assert.match(rollupSql, /p\.time < \$2::timestamptz/);
  assert.match(rollupSql, /p\.is_private IS NOT TRUE AS is_private/);
  assert.match(rollupSql, /p\.visibility_ok IS TRUE AS visibility_ok/);
  assert.match(rollupSql, /current_visibility\.generation AS visibility_generation/);
});

test('privacy rebuild bypasses the completed checkpoint and runs the shared hour slice', () => {
  const source = readFileSync(
    new URL('./backfillStatsRollups.ts', import.meta.url),
    'utf8',
  );
  const rebuild = source.slice(
    source.indexOf('async function rebuildRecentHours'),
    source.indexOf('/**\n * Reconstruct small stats rollups'),
  );
  assert.notEqual(rebuild, '');
  assert.match(rebuild, /HOURLY_ROLLUP_INSERT_SQL/);
  assert.match(rebuild, /DELETE FROM mesh\.packet_hourly_stats/);
  assert.match(rebuild, /LOCK TABLE (?:mesh\.)?packet_hourly_stats IN SHARE ROW EXCLUSIVE MODE/);
  // It must not consult the one-shot historical checkpoint: the whole point is
  // rebuilding hours that checkpoint already considers done.
  assert.doesNotMatch(rebuild, /maintenance_backfill_checkpoints/);
});
