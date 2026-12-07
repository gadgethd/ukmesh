import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import test from 'node:test';
import pg from 'pg';
import { createDatabaseRuntime } from './databaseRuntime.js';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';
import { HOURLY_ROLLUP_KEY, HOURLY_ROLLUP_PRIVACY_KEY, readHourlyRollupLayout } from './hourlyRollup.js';
import { loadMigrationFiles, runMigrations } from './migrations.js';
import { persistEntriesCore } from './packetBatch.js';
import { buildPacketBatchInput } from './packetInput.js';

const endpoint = process.env['TEST_INGEST_DATABASE_URL'];
const migrations = loadMigrationFiles();
const name = '138_rollup_privacy_dimension.sql';
const fromMain = migrations.find(migration => migration.name === name)!;
const devLookup = '138_indexed_identity_lookup.sql';
const mainMigrations = ['136_node_status_radio.sql', '137_owner_role_grants.sql', name];

for (const history of ['clean', 'dev', 'main'] as const) {
  test(`hourly rollup preserves the ${history} schema across migration, ingest and rollback writes`, {
    skip: endpoint ? false : 'owned loopback PostgreSQL fixture required', timeout: 65_000,
  }, async t => {
    const fixture = await createDisposableDatabase(t, endpoint!, 'rollup_history');
    const pool = new pg.Pool({ connectionString: fixture.url, max: 2, options: POST_MOVE_SEARCH_PATH });
    fixture.addCleanup(() => pool.end());
    const runtime = createDatabaseRuntime({ DATABASE_URL: fixture.url });
    fixture.addCleanup(() => runtime.close());
    const expanded = history === 'main';
    const initial = history === 'clean' ? migrations : migrations.filter(migration =>
      expanded ? Number(migration.name.split('_')[0]) < 136 : !mainMigrations.includes(migration.name),
    );
    await bootstrapBaseSchemaFixture(pool, initial);
    if (expanded) {
      // Execute the shipped Main bytes and record them as the old runner did.
      for (const name of mainMigrations) {
        const migration = migrations.find(migration => migration.name === name)!;
        await pool.query(`BEGIN; ${migration.sql} COMMIT;`);
        await pool.query(`INSERT INTO public.schema_migrations (name, checksum_sha256) VALUES ($1, $2)`,
          [name, migration.checksumSha256]);
      }
    }

    await runMigrations(pool);
    assert.deepEqual(await runMigrations(pool), []);
    const layout = await readHourlyRollupLayout((sql, params) => pool.query(sql, params));
    assert.equal(layout, expanded ? 'privacy' : 'legacy');
    const ledger = await pool.query(`SELECT name, checksum_sha256, execution_mode FROM public.schema_migrations
      WHERE name IN ($1, $2) ORDER BY name`, [devLookup, name]);
    assert.deepEqual(ledger.rows, [
      { name: devLookup, checksum_sha256: migrations.find(m => m.name === devLookup)?.checksumSha256, execution_mode: 'transactional' },
      { name, checksum_sha256: fromMain.checksumSha256, execution_mode: expanded ? 'transactional' : 'retained-legacy-rollup-key' },
    ]);
    const audit = await pool.query(`SELECT disposition FROM public.schema_migration_compatibility WHERE migration_name=$1`, [name]);
    assert.deepEqual(audit.rows, expanded ? [] : [{ disposition: 'retained-legacy-rollup-key' }]);
    for (const name of mainMigrations.slice(0, 2)) {
      const row = await pool.query('SELECT checksum_sha256 FROM public.schema_migrations WHERE name=$1', [name]);
      assert.equal(row.rows[0]?.checksum_sha256, migrations.find(migration => migration.name === name)?.checksumSha256);
    }

    const timestamp = (await pool.query<{ time: Date }>(`SELECT date_trunc('hour', now()) - interval '30 minutes' AS time`)).rows[0]!.time;
    const prefix = 'rollup-fixture';
    const input = { ...buildPacketBatchInput({ packetHash: 'rollup-fixture-public', packetType: 3,
      routeType: 1, hopCount: 0, topic: 'meshcore/TST/fixture/packets', rawHex: '00', network: prefix }), time: timestamp };
    const receiver = 'A'.repeat(64);
    await pool.query(`INSERT INTO core.nodes (node_id, name, network) VALUES ($1, 'Fixture 🚫', $2)`, [receiver, prefix]);
    await persistEntriesCore([{ input, observationId: null }, { input: {
      ...input, packetHash: 'rollup-fixture-private', rxNodeId: receiver,
    }, observationId: null }], runtime.ingestQuery, false, runtime.withIngestTransaction);

    const read = () => pool.query(`SELECT packet_count::int AS count${expanded ? ', is_private, visibility_ok' : ''}
      FROM mesh.packet_hourly_stats WHERE network=$1 ORDER BY ${expanded ? 'is_private' : 'hour'}`, [prefix]);
    const expected = expanded ? [
      { count: 1, is_private: false, visibility_ok: true },
      { count: 1, is_private: true, visibility_ok: false },
    ] : [{ count: 2 }];
    assert.deepEqual((await read()).rows, expected);

    await pool.query(`INSERT INTO ops.maintenance_backfill_checkpoints
      (job_name, cursor_value, window_end, rows_processed, completed_at)
      VALUES ('packet-hourly-stats-v1', $1, $2, 0, NOW())`, [timestamp.toISOString(),
      new Date(timestamp.getTime() - 60 * 60_000).toISOString()]);
    await promisify(execFile)(process.execPath, ['--import', 'tsx', 'src/tools/backfillStatsRollups.ts',
      '--apply', '--catch-up-current-hour'], {
      env: { PATH: process.env['PATH'], DATABASE_URL: fixture.url }, timeout: 30_000,
    });
    assert.deepEqual((await read()).rows, expected);
    const auditArgs = ['--import', 'tsx', 'src/tools/statsParityAudit.ts', '--hours', '2', '--network', prefix, '--json'];
    const auditOptions = { env: { PATH: process.env['PATH'], DATABASE_URL: fixture.url }, timeout: 30_000 };
    const totals = JSON.parse((await promisify(execFile)(process.execPath,
      [...auditArgs, '--include-private'], auditOptions)).stdout);
    assert.equal(totals.layout, layout);
    assert.equal(totals.mismatched, 0);
    assert.ok(totals.hours.some((hour: { aggregate: number; legacy: number }) => hour.aggregate === 2 && hour.legacy === 2), JSON.stringify(totals));
    await assert.rejects(promisify(execFile)(process.execPath, auditArgs, auditOptions),
      (error: Error & { code?: number; stdout?: string }) => error.code === 1 && JSON.parse(error.stdout!).comparable === false);

    // A prior writer uses the conflict target from the schema it shipped with.
    await pool.query(`INSERT INTO mesh.packet_hourly_stats
      (network, hour, packet_type, hop_count, route_type, transport_code, region_scope, packet_count)
      SELECT network, hour, packet_type, hop_count, route_type, transport_code, region_scope, 1
      FROM mesh.packet_hourly_stats WHERE network=$1 LIMIT 1
      ON CONFLICT (${HOURLY_ROLLUP_KEY}${expanded ? `, ${HOURLY_ROLLUP_PRIVACY_KEY}` : ''})
      DO UPDATE SET packet_count = mesh.packet_hourly_stats.packet_count + EXCLUDED.packet_count`, [prefix]);
    assert.equal((await read()).rows.reduce((sum, row) => sum + row['count'], 0), 3);
  });
}
