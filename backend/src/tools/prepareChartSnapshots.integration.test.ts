import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import test from 'node:test';
import { promisify } from 'node:util';
import pg from 'pg';
import { bootstrapBaseSchemaFixture } from '../db/fixtures/baseSchema.js';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { CHART_SNAPSHOT_SCHEMA_VERSION } from '../stats/chartSnapshot.js';

const execute = promisify(execFile);
const endpoint = process.env['TEST_SAMPLE_DATABASE_URL'];

test('chart deployment prepares both scopes with runtime privileges on a fresh database', {
  skip: endpoint ? false : 'requires the owned sample PostgreSQL fixture',
  timeout: 120_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'prepare_chart');
  const admin = new pg.Pool({ connectionString: fixture.url });
  fixture.addCleanup(() => admin.end());
  await bootstrapBaseSchemaFixture(admin);
  // Each pool assumes its effective runtime role on connection. Other suites
  // can share the operator-created login roles without changing their passwords.
  function asRole(role: string) {
    const url = new URL(fixture.url);
    url.searchParams.set('options', `-c role=${role}`);
    return url.href;
  }
  for (const role of ['meshcore_api', 'meshcore_worker']) {
    const client = new pg.Client({ connectionString: asRole(role) });
    await client.connect();
    try {
      const result = await client.query(`SELECT current_user AS role,
        has_table_privilege(current_user,'mesh.packets','INSERT') AS can_insert_packets,
        has_table_privilege(current_user,'ops.node_privacy','SELECT') AS can_read_private_policy`);
      assert.deepEqual(result.rows, [{ role, can_insert_packets: false, can_read_private_policy: false }]);
    } finally {
      await client.end();
    }
  }
  await admin.query(`INSERT INTO mesh.packets (time, packet_hash, network, topic)
    VALUES (NOW(), repeat('a', 64), 'ukmesh', 'meshcore/synthetic')`);
  const snapshots = () => admin.query(`SELECT scope_key, schema_version, generated_at,
    payload->'snapshot'->>'status' AS status, payload->'snapshot'->>'scope' AS scope,
    payload->'snapshot'->>'visibilityGeneration' = visibility_generation::text AS current
    FROM analytics.stats_chart_snapshot_versions ORDER BY scope_key`).then(result => result.rows);
  const prepare = (...args: string[]) => execute(process.execPath, ['--import', 'tsx', 'src/tools/prepareChartSnapshots.ts', ...args], {
    cwd: new URL('../../', import.meta.url),
    timeout: 45_000,
    env: { ...process.env, DATABASE_ROLE_ENFORCEMENT: 'true', DATABASE_URL: asRole('meshcore_api'),
      MESHCORE_HTTP_DATABASE_URL: asRole('meshcore_api'), MESHCORE_WORKER_DATABASE_URL: asRole('meshcore_worker'),
      MESHCORE_INGEST_DATABASE_URL: asRole('meshcore_ingest'), OWNER_DATABASE_URL: asRole('meshcore_owner') },
  });
  assert.deepEqual(await snapshots(), []);
  await prepare();
  const ready = await snapshots();
  assert.deepEqual(ready.map(row => row.scope_key), ['test', 'ukmesh']);
  for (const row of ready) {
    assert.equal(row.schema_version, CHART_SNAPSHOT_SCHEMA_VERSION);
    assert.equal(row.status, 'complete');
    assert.equal(row.scope, row.scope_key);
    assert.equal(row.current, true);
  }
  await prepare();
  assert.deepEqual(await snapshots(), ready);

  // Age the whole reporting window. Moving just the publication timestamp
  // would leave a future cutoff, which must trigger an immediate refresh.
  const hour = 3_600_000;
  const end = Date.now() - 29 * 60_000;
  const nearExpiry = new Date(end).toISOString();
  const firstHour = Math.floor(end / hour) - 24;
  const { rows } = await admin.query('SELECT scope_key, payload FROM analytics.stats_chart_snapshot_versions');
  for (const { scope_key, payload } of rows) {
    payload.snapshot.generatedAt = payload.snapshot.windowEnd = nearExpiry;
    // This fixture has one recent reception on ukmesh and none on test.
    const length = Math.ceil(end / hour) - firstHour;
    payload.packetsPerHour = Array.from({ length }, (_, i) => ({
      hour: new Date((firstHour + i) * hour).toISOString(),
      count: i === length - 1 ? payload.summary.totalPackets24h : 0,
    }));
    await admin.query(`UPDATE analytics.stats_chart_snapshot_versions
      SET generated_at = $1, payload = $2 WHERE scope_key = $3`, [nearExpiry, payload, scope_key]);
  }
  const aged = await snapshots();
  await prepare();
  assert.deepEqual(await snapshots(), aged);

  await prepare('--paired-operations');
  const renewed = await snapshots();
  assert.deepEqual(renewed.map(row => row.scope_key), ['test', 'ukmesh']);
  for (const row of renewed) {
    assert.ok(+new Date(row.generated_at) > +new Date(nearExpiry));
    assert.equal(row.current, true);
    assert.equal(row.status, 'complete');
  }
});
