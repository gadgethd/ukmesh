import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import pg from 'pg';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { createOwnerRepository } from './ownerRepository.js';
import { createOwnerService } from './ownerService.js';

const endpoint = process.env['TEST_OWNER_LAST_HOP_DATABASE_URL'];
const moduleUrl = process.env['TEST_OWNER_LAST_HOP_PGLITE_MODULE'];
const options = {
  skip: endpoint || moduleUrl ? false : 'No owner last-hop test database configured',
  timeout: 20_000,
};
if (process.env['CI'] && !endpoint && !moduleUrl) {
  throw new Error('Owner last-hop SQL tests require an explicit test fixture in CI');
}

async function openDatabase(t: TestContext) {
  if (endpoint) {
    const fixture = await createDisposableDatabase(t, endpoint, 'owner_last_hop');
    const db = new pg.Client({ connectionString: fixture.url });
    fixture.addCleanup(() => db.end());
    await db.connect();
    return { exec: (sql: string) => db.query(sql), query: db.query.bind(db) };
  }
  const { PGlite } = await import(moduleUrl!);
  const db = await PGlite.create();
  t.after(() => db.close());
  return db;
}

test('actual last-hop SQL replaces renamed and newly resolved groups during a warm refresh', options, async (t) => {
  const db = await openDatabase(t);
  await db.exec(`
    SET TIME ZONE 'UTC';
    -- The owner SQL is core-qualified after the P1 moves.
    CREATE SCHEMA core;
    CREATE TABLE core.node_identity_nodes (node_id TEXT PRIMARY KEY, name TEXT, role INTEGER, lat DOUBLE PRECISION, lon DOUBLE PRECISION);
    CREATE TABLE core.node_identity_aliases (source_node_id TEXT, canonical_node_id TEXT);
    CREATE TABLE core.node_identity_links (node_a_id TEXT, node_b_id TEXT, force_viable BOOLEAN, itm_viable BOOLEAN, itm_path_loss_db DOUBLE PRECISION);
    CREATE TABLE core.node_identity_packets (
      time TIMESTAMPTZ, packet_hash TEXT, rx_node_id_raw TEXT, rx_node_id TEXT, src_node_id TEXT,
      hop_count INTEGER, rssi DOUBLE PRECISION, snr DOUBLE PRECISION, path_hashes TEXT[], packet_type INTEGER
    );
    CREATE FUNCTION meshcore_canonical_node_id(value TEXT) RETURNS TEXT LANGUAGE SQL AS $$ SELECT value $$;
    -- Use TimescaleDB's native function when the database template includes it.
    -- Plain PostgreSQL and PGlite supply the identical fixed-width UTC buckets.
    DO $setup$
    BEGIN
      IF to_regprocedure('time_bucket(interval,timestamptz)') IS NULL THEN
        CREATE FUNCTION time_bucket(width INTERVAL, value TIMESTAMPTZ) RETURNS TIMESTAMPTZ LANGUAGE SQL
          AS $$ SELECT date_bin(width, value, TIMESTAMPTZ '2000-01-03 00:00:00+00') $$;
      END IF;
    END
    $setup$;
    INSERT INTO core.node_identity_nodes (node_id, name, role) VALUES ('BB01', 'Owner', 2), ('AA01', 'Peer', 2);
    INSERT INTO core.node_identity_packets VALUES
      (date_trunc('hour', NOW()) - INTERVAL '2 hours' + INTERVAL '10 minutes', 'historical', 'BB01', 'BB01', 'AA01', 0, -90, 4, '{}', 5),
      (date_trunc('hour', NOW()) - INTERVAL '1 hour' + INTERVAL '10 minutes', 'direct-1', 'BB01', 'BB01', 'AA01', 0, -90, 4, '{}', 5),
      (date_trunc('hour', NOW()) - INTERVAL '1 hour' + INTERVAL '11 minutes', 'direct-2', 'BB01', 'BB01', 'AA01', 0, -92, 2, '{}', 5),
      (date_trunc('hour', NOW()) - INTERVAL '1 hour' + INTERVAL '12 minutes', 'unresolved', 'BB01', 'BB01', 'CC02', 1, -94, 1, '{CC}', 5);
  `);
  const repository = createOwnerRepository({ query: (sql, params) => db.query(sql, params) });
  const service = createOwnerService({
    repository,
    ownerLiveCache: new Map(), ownerLiveCacheTtlMs: 15_000,
    ownerDashboardCacheTtlMs: 20_000, ownerLastHopCacheTtlMs: 60_000,
    verifyMqttCredentials: async () => true,
    resolveOwnerNodeIds: async () => [], autoLinkOwnerNodeIds: async () => [],
    buildOwnerDashboard: async () => ({ nodes: [] }), invalidateOwnerNodeIdCache: () => {},
  });
  t.after(() => service.close());
  const first = await service.getOwnerLastHopStrength(['BB01'], 'BB01');
  assert.equal(first.points.length, 3);
  const latest = first.points.at(-1)!.bucket;
  const history = first.points.filter(point => point.bucket < latest);
  assert.deepEqual(first.points.filter(point => point.bucket === latest).map(point => [point.lastHopName, point.resolution, point.sampleCount]), [
    ['Peer', 'direct', 2], ['Unresolved', 'unresolved', 1],
  ]);

  const sharedScope = await service.getOwnerLastHopStrength(['AA01', 'BB01'], 'BB01');
  assert.ok(sharedScope.points.every(point => point.resolution === 'unresolved'));
  assert.equal(sharedScope.points.reduce((sum, point) => sum + point.sampleCount, 0), 4);
  assert.strictEqual(await service.getOwnerLastHopStrength(['BB01', 'AA01', 'BB01'], 'BB01'), sharedScope);
  assert.strictEqual(await service.getOwnerLastHopStrength(['BB01'], 'BB01'), first);

  await db.exec(`
    UPDATE core.node_identity_nodes SET name = 'Renamed peer' WHERE node_id = 'AA01';
    INSERT INTO core.node_identity_nodes (node_id, name, role) VALUES ('CC01', 'New peer', 2);
  `);
  await service.refreshOwnerLastHopStrength(['BB01'], 'BB01', 7, 0);
  const refreshed = await service.getOwnerLastHopStrength(['BB01'], 'BB01');
  assert.deepEqual(refreshed.points.filter(point => point.bucket < latest), history);
  assert.deepEqual(refreshed.points.filter(point => point.bucket === latest).map(point => [
    point.lastHopNodeId, point.lastHopName, point.resolution, point.sampleCount, point.avgSnr, point.avgRssi,
  ]), [
    ['AA01', 'Renamed peer', 'direct', 2, 3, -91], ['CC01', 'New peer', 'resolved', 1, 1, -94],
  ]);
  assert.equal(refreshed.points.reduce((total, point) => total + point.sampleCount, 0), 4, 'regrouping must not double-count packets');

  await db.query('DELETE FROM core.node_identity_packets WHERE time >= $1::timestamptz', [latest]);
  await service.refreshOwnerLastHopStrength(['BB01'], 'BB01', 7, 0);
  assert.deepEqual((await service.getOwnerLastHopStrength(['BB01'], 'BB01')).points, history,
    'an empty refreshed query removes the vanished current groups');

  await db.exec(`
    INSERT INTO core.node_identity_nodes (node_id, name, role) VALUES ('CC02', 'Viable peer', 2);
    INSERT INTO core.node_identity_aliases VALUES ('BB02', 'BB01');
    INSERT INTO core.node_identity_packets VALUES
      (NOW(), 'aliased-inference', 'BB02', 'BB01', 'AA01', 1, -93, 3, '{CC}', 5);
    INSERT INTO core.node_identity_links VALUES ('CC02', 'BB01', true, false, NULL);
  `);
  const reverse = await repository.fetchLastHopStrength(['BB01'], ['BB01']);
  assert.deepEqual(reverse.rows.filter(row => row.resolution === 'inferred')
    .map(row => [row.last_hop_node_id, row.sample_count]), [['CC02', 1]]);
  await db.exec(`UPDATE core.node_identity_links SET node_a_id = node_b_id, node_b_id = node_a_id`);
  assert.deepEqual((await repository.fetchLastHopStrength(['BB01'], ['BB01'])).rows, reverse.rows);
});
