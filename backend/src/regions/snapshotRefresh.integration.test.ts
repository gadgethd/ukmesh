import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { BASE_SCHEMA_BOOTSTRAP_ENV } from '../db/migrations.js';
import { generateSampleDataset } from '../tools/generateSampleDataset.js';
import { loadSampleDataset } from '../tools/loadSampleDataset.js';
import { prepareSampleDataset } from '../tools/prepareSampleDataset.js';
import { rebuildRegionParticipation } from '../tools/rebuildRegionParticipation.js';
import { assertLocalDatabaseUrl } from '../tools/sampleData.js';
import { readPublicResponseGeneration } from '../privacy/responseGeneration.js';
import { holdScopedPackets, readHeldScopedPackets, readScopedPackets, type ScopedPacketRow } from './scopedPackets.js';
import { regionRebuildSettings } from './rebuildSettings.js';
import { RegionSnapshotRefresher } from './snapshotRefresh.js';
import { runRegionSnapshotChild } from './snapshotChild.js';
import { withHeavyWorkAdmission } from '../analysis/heavyWorkAdmission.js';
import { convergePacketVisibility } from '../privacy/convergence.js';
import { pathToFileURL } from 'node:url';

const endpoint = process.env['TEST_SAMPLE_DATABASE_URL'];
test('region repair follows real privacy convergence, certifies complete empty results and rejects partial publication', {
  skip: endpoint ? false : 'owned TEST_SAMPLE_DATABASE_URL required', timeout: 180_000,
}, async t => {
  assertLocalDatabaseUrl(endpoint!);
  t.mock.method(console, 'log', () => undefined);
  t.mock.method(console, 'error', () => undefined);
  const admin = new pg.Pool({ connectionString: endpoint, max: 1 });
  const name = `region_snapshot_${process.pid}_${Date.now()}`;
  const url = new URL(endpoint!); url.pathname = `/${name}`;
  await admin.query(`CREATE DATABASE ${name}`);
  const pool = new pg.Pool({ connectionString: url.href, max: 3, options: POST_MOVE_SEARCH_PATH });
  const directory = await mkdtemp(path.join(os.tmpdir(), 'ukmesh-region-fixture-'));
  const environment = ['DATABASE_URL','MESHCORE_WORKER_DATABASE_URL','REGION_SCOPE_ALLOW_EMPTY','REGION_SCOPE_MAX_PACKETS','REGION_SCOPE_MAX_NODES','REGION_SCOPE_WORK_MEM_KB','REGION_SCOPE_BITMAP_SCAN','DATABASE_ANALYTICS_RANDOM_PAGE_COST','DATABASE_ANALYTICS_EFFECTIVE_CACHE_SIZE',BASE_SCHEMA_BOOTSTRAP_ENV];
  const previous = new Map(environment.map(key => [key, process.env[key]]));
  t.after(async () => {
    for (const [key, value] of previous) { if (value === undefined) delete process.env[key]; else process.env[key] = value; }
    await pool.end(); await admin.query(`DROP DATABASE ${name} WITH (FORCE)`); await admin.end();
    await rm(directory, { recursive: true, force: true });
  });
  await bootstrapBaseSchemaFixture(pool);
  await generateSampleDataset(['--data-dir', directory, '--count', '25']);
  await loadSampleDataset(['--data-dir', directory, '--database-url', url.href, '--reset', '--fast']);
  // Exercise full suppression with a private source, independent of its relay prefix.
  await pool.query("UPDATE mesh.packets SET src_node_id = 'AABB' || repeat('22', 30)");
  await prepareSampleDataset(url.href);
  process.env['DATABASE_URL'] = url.href;
  process.env['MESHCORE_WORKER_DATABASE_URL'] = url.href;
  process.env['REGION_SCOPE_ALLOW_EMPTY'] = '1';
  process.env['DATABASE_ANALYTICS_RANDOM_PAGE_COST'] = '4';
  process.env['DATABASE_ANALYTICS_EFFECTIVE_CACHE_SIZE'] = '512MB';
  process.env['REGION_SCOPE_WORK_MEM_KB'] = '16384';
  process.env['REGION_SCOPE_BITMAP_SCAN'] = '0';
  const plannerSessions: Array<{ random_page_cost: string; effective_cache_size: string; work_mem: string; enable_bitmapscan: string }> = [];
  const connect = pg.Pool.prototype.connect as (...args: unknown[]) => any;
  t.mock.method(pg.Pool.prototype, 'connect', function(this: pg.Pool, ...args: unknown[]) {
    const pending = connect.apply(this, args);
    if (args.length || this.options.application_name !== 'meshcore-regions-rebuild') return pending;
    return pending.then(async (client: pg.PoolClient) => {
      try {
        const result = await client.query("SELECT current_setting('random_page_cost') AS random_page_cost, current_setting('effective_cache_size') AS effective_cache_size, current_setting('work_mem') AS work_mem, current_setting('enable_bitmapscan') AS enable_bitmapscan");
        plannerSessions.push(result.rows[0]); return client;
      } catch (error) { client.release(true); throw error; }
    });
  });
  const query = (sql: string, params?: unknown[]) => pool.query(sql, params);
  const certificate = async () => (await pool.query(`SELECT visibility_generation::text, scoped_packets, decoded_packets, window_days FROM core.region_scope_run WHERE id`)).rows[0];
  const fingerprint = async (logical = false) => (await pool.query(`SELECT md5(COALESCE(string_agg(CASE WHEN $1 THEN (value::jsonb - 'computed_at' - 'finished_at' - 'updated_at')::text ELSE value END, '' ORDER BY value),'')) AS value FROM (
    SELECT to_jsonb(r)::text AS value FROM core.region_scope_stats r
    UNION ALL SELECT to_jsonb(r)::text FROM core.region_scope_members r
    UNION ALL SELECT to_jsonb(r)::text FROM core.repeater_scope_status r
    UNION ALL SELECT to_jsonb(r)::text FROM core.region_scope_unattributed r
    UNION ALL SELECT to_jsonb(r)::text FROM core.region_scope_run r) rows`, [logical])).rows[0].value;
  let runs = 0;
  const refresher = new RegionSnapshotRefresher({ query, settings: regionRebuildSettings(), run: async () => { runs++; await rebuildRegionParticipation(); return 'completed'; } });
  const signal = new AbortController().signal;
  assert.equal(await refresher.runOnce(signal), 'rebuilt');
  assert.ok(plannerSessions.length > 0, 'actual analytical admission session observed');
  for (const observed of plannerSessions) assert.deepEqual(observed,
    { random_page_cost: '4', effective_cache_size: '512MB', work_mem: '16MB', enable_bitmapscan: 'off' });
  assert.equal((await pool.query('SHOW enable_bitmapscan')).rows[0].enable_bitmapscan, 'on',
    'regional planner options must not change unrelated sessions');
  const firstGeneration = await readPublicResponseGeneration(query);
  assert.equal((await certificate()).visibility_generation, String(firstGeneration));
  assert.equal(Number((await certificate()).scoped_packets), 13);
  assert.equal(Number((await pool.query('SELECT COUNT(*) AS n FROM core.region_scope_members')).rows[0].n), 2);
  process.env['REGION_SCOPE_BITMAP_SCAN'] = '1';
  process.env['REGION_SCOPE_MAX_PACKETS'] = '13';
  await rebuildRegionParticipation();
  assert.equal(plannerSessions.at(-1)?.enable_bitmapscan, 'on', 'the explicit regional override reaches a real session');
  assert.equal((await certificate()).visibility_generation, String(firstGeneration));
  assert.equal(Number((await certificate()).scoped_packets), 13);
  process.env['REGION_SCOPE_BITMAP_SCAN'] = '0';
  const unpaged = await fingerprint(true);
  process.env['REGION_SCOPE_MAX_PACKETS'] = '2';
  await rebuildRegionParticipation();
  assert.equal(await fingerprint(true), unpaged, 'multiple small units preserve every classification, member, cluster and packet count');
  delete process.env['REGION_SCOPE_MAX_PACKETS'];
  await t.test('a relay counts one unscoped packet across receivers and prefix widths', async () => {
    const west = 'AABB' + '22'.repeat(30);
    const east = 'CCDD' + '33'.repeat(30);
    const counts = async () => (await pool.query<{ node_id: string; n: number }>(
      `SELECT node_id, unscoped_packets_7d AS n FROM core.repeater_scope_status
       WHERE node_id IN ($1, $2) ORDER BY node_id`, [west, east])).rows;
    const before = await counts();
    assert.equal(before.length, 2);
    try {
      await pool.query(`INSERT INTO mesh.packets
        (time, network, packet_hash, topic, route_type, path_hashes, rx_node_id,
         raw_hex, path_hash_size_bytes, visibility_ok, is_private, observation_id)
        SELECT now() - interval '1 hour', 'ukmesh', 'UNSCOPED-' || kind, 'synthetic/region', route, path,
               receiver, '01', width, TRUE, FALSE, gen_random_uuid()
        FROM (VALUES
          ('shared', 'first', 1, ARRAY['AABB','CCDD'], 2),
          ('shared', 'second', 1, ARRAY['AABB22','CCDD33'], 3),
          ('other', 'third', 1, ARRAY['aabb22','AABB22'], 3),
          ('unresolved', 'fourth', 1, ARRAY['AABB55'], 3),
          ('direct', 'fifth', 2, ARRAY['CCDD33'], 3)
        ) AS evidence(kind, receiver, route, path, width)`);
      await rebuildRegionParticipation();
      assert.deepEqual(await counts(), [
        { node_id: west, n: before[0]!.n + 2 },
        { node_id: east, n: before[1]!.n + 1 },
      ]);
    } finally {
      await pool.query("DELETE FROM mesh.packets WHERE packet_hash LIKE 'UNSCOPED-%'");
      await rebuildRegionParticipation();
    }
  });
  await t.test('only unambiguous transport floods contribute a named path', async () => {
    const reader = await pool.connect();
    await reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    try {
      await reader.query(`INSERT INTO mesh.packets
        (time, network, packet_hash, topic, route_type, path_hashes, rx_node_id,
         raw_hex, path_hash_size_bytes, visibility_ok, is_private, observation_id)
        SELECT now() - interval '2 hours', 'ukmesh', 'EVIDENCE-' || kind, 'synthetic/region', route, path,
               'fixture', raw, width, TRUE, FALSE, gen_random_uuid()
        FROM (VALUES
          ('direct', 3, ARRAY['AABB'], '031234000041AABB01', 2),
          ('mixed', 0, ARRAY['ABCD'], '001234000041ABCD01', 2),
          ('mixed', 0, ARRAY['DCBA'], '005678000041DCBA01', 2),
          ('normal', 0, ARRAY['AABBCC'], '001234000081AABBCC02', 3),
          ('normal', 0, ARRAY['AABB'], '001234000081AABBCC02', 3),
          ('normal', 3, ARRAY['112233'], '03123400008111223302', 3)
        ) AS evidence(kind, route, path, raw, width)`);
      const result: ScopedPacketRow[] = [];
      await readScopedPackets(reader, regionRebuildSettings(),
        row => { if (row.packet_hash.startsWith('EVIDENCE-')) result.push(row); }, () => {});
      assert.deepEqual(result.map(r => r.packet_hash), ['EVIDENCE-mixed', 'EVIDENCE-normal']);
      assert.equal(result[0]!.raw, null);
      assert.deepEqual(result[1]!.elems, ['AABBCC']);
      assert.equal(result[1]!.raw, '001234000081AABBCC02');
    } finally {
      await reader.query('ROLLBACK');
      reader.release();
    }
  });
  await t.test('same-hash receptions cross aliases and page limits; late arrivals first appear on the next refresh', async () => {
    const reader = await pool.connect();
    const insert = (network: string, hash: string, element: string, age: string, visible = true) => pool.query(
      `INSERT INTO mesh.packets (time, network, packet_hash, topic, route_type, path_hashes,
          rx_node_id, raw_hex, path_hash_size_bytes, visibility_ok, is_private, observation_id)
        VALUES (now() - $4::interval,$1,$2,'synthetic/region',0,ARRAY[$3::text],
          $3,$3,CASE WHEN $5 THEN 1 ELSE 2 END,$5,NOT $5,gen_random_uuid())`, [network, hash, element, age, visible]);
    const read = async (autoPacketBitmap = false) => {
      const result: ScopedPacketRow[] = [];
      await readScopedPackets(reader, { ...regionRebuildSettings(), maxPackets: 1, autoPacketBitmap },
        row => { if (row.packet_hash.startsWith('REGION-FIXTURE-')) result.push(row); }, () => {});
      return result;
    };
    try {
      const shared = 'REGION-FIXTURE-M';
      await insert('ukmesh', shared, 'A1', '2 days');
      await insert('teesside', shared, 'B2', '1 day');
      await insert('northeast', shared, 'C3', '3 days');
      await insert('northeast', shared, 'D4', '1 hour', false);
      await insert('test', shared, 'E5', '1 hour');
      await insert('ukmesh', 'REGION-FIXTURE-OLD', 'F6', '93 days');
      await insert('ukmesh', 'REGION-FIXTURE-FUTURE', 'F7', '-1 day');
      await reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      await reader.query('SELECT transaction_timestamp()');
      await insert('ukmesh', 'REGION-FIXTURE-Z', 'F8', '1 hour');
      await reader.query('SET LOCAL enable_bitmapscan = off');
      const snapshot = await read(true);
      assert.equal((await reader.query('SHOW enable_bitmapscan')).rows[0].enable_bitmapscan, 'off');
      assert.deepEqual(await read(false), snapshot, 'automatic and bitmap-disabled planning retain identical public groups');
      assert.deepEqual(snapshot.map(row => row.packet_hash), [shared]);
      assert.deepEqual(snapshot[0]!.elems, ['A1', 'B2', 'C3']);
      assert.deepEqual(snapshot[0]!.observers, ['A1', 'B2', 'C3']);
      assert.equal(snapshot[0]!.raw, 'B2');
      await reader.query('COMMIT');
      await reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      assert.deepEqual((await read()).map(row => row.packet_hash), [shared, 'REGION-FIXTURE-Z']);
    } finally {
      await reader.query('ROLLBACK'); reader.release();
      await pool.query("DELETE FROM mesh.packets WHERE packet_hash LIKE 'REGION-FIXTURE-%'");
    }
  });
  await t.test('held regional rows retain ordered privacy parity after releasing the source snapshot', async () => {
    const reader = await pool.connect();
    try {
      // Seed already-classified rows without running the decoder on invented raw
      // bytes. The surrounding cases exercise production privacy convergence.
      await reader.query('BEGIN');
      await reader.query('SET LOCAL session_replication_role = replica');
      await reader.query(`INSERT INTO mesh.packets(time,packet_hash,topic,network,route_type,raw_hex,
          rx_node_id,path_hashes,path_hash_size_bytes,is_private,visibility_ok)
        SELECT now()-interval '7 days'+i*interval '1 second',
          'REGION-HELD-'||md5((i%48_000)::text),'synthetic/held','ukmesh',
          CASE WHEN i%3=0 THEN 1 ELSE 0 END,md5(i::text),left(md5((i%2000)::text),12),
          ARRAY['AABB',(i%17)::text],1,i%11=0,i%11<>0
        FROM generate_series(1, 80000) i`);
      await reader.query('COMMIT');
      await pool.query('ANALYZE mesh.packets');
      await reader.query("SET temp_file_limit = '384MB'");
      await reader.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      await reader.query("SET LOCAL random_page_cost = 4");
      await reader.query("SET LOCAL effective_cache_size = '512MB'");
      await reader.query('SET LOCAL ROLE meshcore_worker');
      const settings = regionRebuildSettings();
      const expected: ScopedPacketRow[] = [], actual: ScopedPacketRow[] = [];
      await readScopedPackets(reader, { ...settings, autoPacketBitmap: false },
        row => { expected.push(row); }, () => {});
      const maxRows = await holdScopedPackets(reader, { ...settings, maxPackets: 16_384 });
      assert.ok(maxRows !== undefined, 'the fixture enters the held-reader path');
      assert.ok(expected.length > 20_000, `the reference included only ${expected.length} public groups`);
      const before = await reader.query("SELECT current_setting('temp_file_limit') AS cap, pg_backend_pid() AS pid");
      assert.equal(before.rows[0].cap, '384MB', 'a stricter operator cap is preserved');
      await reader.query('COMMIT');
      const state = await pool.query('SELECT backend_xmin FROM pg_stat_activity WHERE pid=$1', [before.rows[0].pid]);
      assert.equal(state.rows[0].backend_xmin, null);
      await pool.query("DELETE FROM mesh.packets WHERE packet_hash LIKE 'REGION-HELD-%'");
      assert.equal(await readHeldScopedPackets(reader, maxRows, row => { actual.push(row); }, () => {}), expected.length);
      assert.deepEqual(actual, expected, 'a later deletion cannot alter the held public workset');
      await reader.query('RESET temp_file_limit');
      await reader.query('BEGIN');
      await reader.query('SET LOCAL ROLE meshcore_worker');
      await reader.query('SELECT ops.cap_region_cursor_temp()');
      assert.equal((await reader.query('SHOW temp_file_limit')).rows[0].temp_file_limit, '512MB');
      await reader.query('COMMIT');
      assert.equal((await reader.query('SHOW temp_file_limit')).rows[0].temp_file_limit, '-1');
      const grants = await reader.query(`SELECT
        has_function_privilege('meshcore_api','ops.cap_region_cursor_temp()','execute') AS api,
        has_function_privilege('meshcore_worker','ops.cap_region_cursor_temp()','execute') AS worker`);
      assert.deepEqual(grants.rows[0], { api: false, worker: true });
    } finally {
      await reader.query('ROLLBACK');
      await reader.query('RESET temp_file_limit');
      reader.release(true);
      await pool.query("DELETE FROM mesh.packets WHERE packet_hash LIKE 'REGION-HELD-%'");
    }
  });
  await t.test('unknown packets from successive hash ranges contribute to the same published cluster', async () => {
    await pool.query(`INSERT INTO mesh.packets (time, network, packet_hash, topic, route_type,
        rx_node_id, raw_hex, path_hash_size_bytes, path_hashes, observation_id)
      SELECT now() - interval '1 hour', 'ukmesh', 'REGION-CLUSTER-' || lpad(i::text,3,'0'),
             'synthetic/region', 0, n.node_id, 'FF', 1, ARRAY[]::text[], gen_random_uuid()
        FROM generate_series(12,1,-1) i CROSS JOIN LATERAL (
          SELECT node_id FROM core.nodes WHERE network='ukmesh' AND lat IS NOT NULL AND lon IS NOT NULL
            AND name NOT LIKE '%🚫%' ORDER BY node_id LIMIT 1
        ) n`);
    try {
      process.env['REGION_SCOPE_MAX_PACKETS'] = '1000';
      await rebuildRegionParticipation();
      const oneUnit = await fingerprint(true);
      const {rows: [cluster]} = await pool.query('SELECT max(packets)::int AS n FROM core.region_scope_unattributed');
      assert.ok(cluster.n >= 12, 'the synthetic footprint was published');
      process.env['REGION_SCOPE_MAX_PACKETS'] = '2';
      await rebuildRegionParticipation();
      assert.equal(await fingerprint(true), oneUnit, 'cluster IDs, geography, top nodes and ordering survive unit transitions');
    } finally {
      delete process.env['REGION_SCOPE_MAX_PACKETS'];
      await pool.query("DELETE FROM mesh.packets WHERE packet_hash LIKE 'REGION-CLUSTER-%'");
    }
    await rebuildRegionParticipation();
  });
  const beforeCapacity = await fingerprint();
  const publisher = await pool.connect();
  try {
    await publisher.query("SELECT pg_advisory_lock(hashtext('meshcore-region-snapshot-publish'))");
    await assert.rejects(rebuildRegionParticipation(), /PUBLISHER_BUSY/);
    assert.equal(await fingerprint(), beforeCapacity);
  } finally {
    await publisher.query("SELECT pg_advisory_unlock(hashtext('meshcore-region-snapshot-publish'))"); publisher.release();
  }
  // Real privacy triggers enqueue rematerialization. A pending generation
  // withholds the producer until the existing convergence tool certifies it.
  const blocker = await pool.connect();
  let raced: Promise<unknown> | undefined;
  try {
    await blocker.query('BEGIN');
    await blocker.query('LOCK core.region_scope_stats IN SHARE MODE');
    // Pause the real producer after it has read the source, at publication.
    raced = rebuildRegionParticipation().then(() => undefined, error => error);
    let waiting = false;
    for (let attempt = 0; attempt < 60; attempt++) {
      waiting = (await pool.query(`SELECT EXISTS (SELECT 1 FROM pg_stat_activity
        WHERE application_name='meshcore-regions-rebuild'
          AND query='DELETE FROM core.region_scope_stats' AND wait_event_type='Lock') AS waiting`)).rows[0].waiting;
      if (waiting) break;
      await delay(25);
    }
    assert.equal(waiting, true, 'the publication transaction reaches the held table lock');
    await pool.query("UPDATE core.nodes SET name='Synthetic private 🚫' WHERE node_id LIKE 'AABB%'");
    await blocker.query('COMMIT');
    assert.match(String(await raced), /GENERATION_UNAVAILABLE|VISIBILITY_CHANGED/);
    assert.equal(await fingerprint(), beforeCapacity, 'a concurrent privacy change rolls back all snapshot writes');
  } finally {
    await blocker.query('ROLLBACK'); blocker.release();
    await raced;
  }
  await assert.rejects(readPublicResponseGeneration(query), /GENERATION_UNAVAILABLE/);
  assert.equal(await refresher.runOnce(signal), 'unavailable');
  assert.equal(runs, 1);
  assert.equal(await fingerprint(), beforeCapacity);
  await prepareSampleDataset(url.href);
  const privateGeneration = await readPublicResponseGeneration(query);
  assert.ok(privateGeneration > firstGeneration);
  assert.equal(await refresher.runOnce(signal), 'rebuilt');
  const empty = await certificate();
  assert.equal(empty.visibility_generation, String(privateGeneration));
  assert.equal(Number(empty.scoped_packets), 0);
  assert.equal(Number(empty.decoded_packets), 0);
  assert.equal(Number((await pool.query('SELECT COUNT(*) AS n FROM core.region_scope_members')).rows[0].n), 0);
  // A valid public corpus can become available again without an HTTP rebuild.
  await pool.query("UPDATE core.nodes SET name='Synthetic west' WHERE node_id LIKE 'AABB%'");
  await prepareSampleDataset(url.href);
  assert.equal(await refresher.runOnce(signal), 'rebuilt');
  assert.equal(Number((await certificate()).scoped_packets), 13);
  assert.equal(Number((await pool.query('SELECT COUNT(*) AS n FROM core.region_scope_members')).rows[0].n), 2);
  const waitFor = async (read: () => Promise<boolean>, description: string) => {
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline) {
      if (await read()) return;
      await delay(10);
    }
    assert.fail(description);
  };
  const regionActivity = async () => (await pool.query<{ pid: number; waiting: boolean; claims: number }>(`
    SELECT activity.pid, activity.wait_event_type = 'Lock' AS waiting,
      (SELECT COUNT(*)::int FROM pg_locks locks
        WHERE locks.pid = activity.pid AND locks.locktype = 'advisory' AND locks.granted) AS claims
    FROM pg_stat_activity activity
    WHERE activity.datname = current_database() AND activity.application_name = 'meshcore-regions-rebuild'
  `)).rows;
  await t.test('a queued cold chart acquires between complete region units without losing the region snapshot', async () => {
    const baseline = await fingerprint(true);
    const stamp = await fingerprint();
    const barrier = await pool.connect();
    let permit!: () => void;
    const held = new Promise<void>(resolve => { permit = resolve; });
    let region: Promise<unknown> | undefined, chart: Promise<unknown> | undefined;
    let chartOwns = false;
    process.env['REGION_SCOPE_MAX_PACKETS'] = '2';
    try {
      await barrier.query('BEGIN');
      await barrier.query('LOCK mesh.packets IN ACCESS EXCLUSIVE MODE');
      region = rebuildRegionParticipation().then(() => true, error => error);
      await waitFor(async () => {
        const active = await regionActivity();
        return active.some(s => s.claims === 2) && active.some(s => s.waiting);
      }, 'region owns the shared claim and its own publisher fence before the chart arrives');
      chart = withHeavyWorkAdmission({ pool, workload: 'chart-refresh:ukmesh', requestRegionHandoff: true,
        task: async () => { chartOwns = true; await held; } }).then(() => true, error => error);
      await waitFor(async () => (await pool.query(`SELECT EXISTS (
        SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted
          AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
      ) AS waiting`)).rows[0].waiting, 'urgent chart is queued in PostgreSQL');
      await barrier.query('ROLLBACK');
      await waitFor(async () => chartOwns, 'cold chart receives the shared claim');
      assert.equal(await fingerprint(), stamp, 'the region has not published partial output');
      const active = await regionActivity();
      assert.ok(active.some(row => row.claims === 1), 'pinned region publisher survives the handoff');
      assert.ok(active.every(row => row.claims < 2), 'the chart and region never hold the heavy claim together');
      permit();
      assert.equal(await chart, true);
      assert.equal(await region, true);
      assert.equal(await fingerprint(true), baseline, 'all packet ranges publish together after the handoff');
    } finally {
      permit();
      await barrier.query('ROLLBACK'); barrier.release();
      await Promise.all([region, chart]);
      delete process.env['REGION_SCOPE_MAX_PACKETS'];
    }
  });
  // Corrupting the decode inputs must not convert a nonempty corpus into a
  // successful empty publication, even with the automatic empty-result opt-in.
  const previousSnapshot = await fingerprint();
  await pool.query("UPDATE mesh.packets SET raw_hex='FF' WHERE route_type IN (0,3)");
  await assert.rejects(rebuildRegionParticipation(), /no scoped packets decoded/);
  assert.equal(await fingerprint(), previousSnapshot);
  assert.equal(await refresher.runOnce(signal), 'fresh');


  const childScript = path.join(directory, 'region-child.mjs');
  // Existing snapshotChild.script seam; execute the actual source export through
  // the installed loader without requiring an unrelated stale dist build.
  await writeFile(childScript, `import { tsImport } from ${JSON.stringify(new URL('../../node_modules/tsx/dist/esm/api/index.mjs', import.meta.url).href)};
const { rebuildRegionParticipation } = await tsImport(${JSON.stringify(new URL('../tools/rebuildRegionParticipation.ts', import.meta.url).href)}, { parentURL: import.meta.url });
await rebuildRegionParticipation();
`);
  const childOptions = { script: pathToFileURL(childScript), timeoutMs: 30_000,
    env: { DATABASE_URL: url.href, MESHCORE_WORKER_DATABASE_URL: url.href } };
  // Run the actual source CLI entrypoint and its fixed background argument,
  // rather than relying on a dist build from a different candidate.
  const backgroundOptions = { ...childOptions,
    script: new URL('../tools/rebuildRegionParticipation.ts', import.meta.url),
    env: { ...childOptions.env, NODE_OPTIONS: `${process.env['NODE_OPTIONS'] ?? ''} --import=${new URL('../../node_modules/tsx/dist/loader.mjs', import.meta.url).href}`.trim() },
  };

  await t.test('the actual region export waits for shared admission and reads the new generation after admission', async () => {
    const before = await fingerprint();
    const beforeGeneration = await readPublicResponseGeneration(query);
    let entered = false, release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const holding = new AbortController();
    const held = withHeavyWorkAdmission({ pool, workload: 'fixture-prepare', signal: holding.signal, task: async () => {
      entered = true; await gate;
    } }).then(() => undefined, error => error);
    let running: Promise<unknown> | undefined;
    try {
      await waitFor(async () => entered, 'the external fixture owner acquires heavy admission');
      running = rebuildRegionParticipation().then(() => undefined, error => error);
      await waitFor(async () => (await regionActivity()).length === 1, 'the region child connects with one admission client');
      const waiting = await regionActivity();
      assert.equal(waiting[0]!.claims, 0, 'private publisher ownership starts only after shared admission');
      assert.equal(await fingerprint(), before, 'no snapshot changes while admission is unavailable');
      await pool.query("UPDATE core.nodes SET name='Synthetic private 🚫' WHERE node_id LIKE 'AABB%'");
      const desired = (await pool.query('SELECT generation::text FROM ops.public_visibility_state WHERE singleton')).rows[0].generation;
      await convergePacketVisibility(pool, { apply: true, expectedGeneration: desired });
      const current = await readPublicResponseGeneration(query);
      assert.ok(current > beforeGeneration);
      release();
      assert.equal(await held, undefined);
      assert.equal(await running, undefined);
      assert.equal((await certificate()).visibility_generation, String(current));
      assert.equal(Number((await certificate()).scoped_packets), 0, 'current private corpus is certified empty');
      await waitFor(async () => (await regionActivity()).length === 0, 'owned region pool closes after completion');
    } finally {
      release(); holding.abort(new Error('owned admission holder cleanup')); await held; await running;
    }
  });

  await t.test('a failed task discards a session retaining the existing private publisher claim', async () => {
    const expected = new Error('owned dirty-session failure');
    let dirtyPid = 0;
    await assert.rejects(withHeavyWorkAdmission({ pool, workload: 'region-snapshot', task: async session => {
      dirtyPid = Number((await session.query('SELECT pg_backend_pid() AS pid')).rows[0].pid);
      assert.equal((await session.query("SELECT pg_try_advisory_lock(hashtext('meshcore-region-snapshot-publish')) AS locked")).rows[0].locked, true);
      assert.equal(Number((await session.query("SELECT COUNT(*)::int AS n FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND granted")).rows[0].n), 2);
      throw expected; // Deliberately leave the nested session claim for its owning helper.
    } }), error => error === expected);
    await waitFor(async () => !(await pool.query('SELECT 1 FROM pg_stat_activity WHERE pid=$1', [dirtyPid])).rowCount,
      'failed admission session is destroyed rather than returned idle');
    await withHeavyWorkAdmission({ pool, workload: 'region-snapshot', task: async session => {
      assert.notEqual(Number((await session.query('SELECT pg_backend_pid() AS pid')).rows[0].pid), dirtyPid);
      const privateLock = await session.query("SELECT pg_try_advisory_lock(hashtext('meshcore-region-snapshot-publish')) AS locked");
      assert.equal(privateLock.rows[0].locked, true, 'both shared and private claims are reacquired');
      assert.equal((await session.query("SELECT pg_advisory_unlock(hashtext('meshcore-region-snapshot-publish')) AS unlocked")).rows[0].unlocked, true);
    } });
  });

  await t.test('a busy background child defers without publication and the next poll publishes the fresh generation', async () => {
    const before = await fingerprint();
    const beforeGeneration = await readPublicResponseGeneration(query);
    let release!: () => void, entered = false, holderPid = 0;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const held = withHeavyWorkAdmission({ pool, workload: 'fixture-prepare', task: async session => {
      holderPid = Number((await session.query('SELECT pg_backend_pid() AS pid')).rows[0].pid);
      entered = true; await gate;
    } }).then(() => undefined, error => error);
    const shutdown = new AbortController();
    const refresh = new RegionSnapshotRefresher({ query, settings: regionRebuildSettings(),
      run: signal => runRegionSnapshotChild(signal, backgroundOptions) });
    let running: Promise<unknown> | undefined;
    try {
      await waitFor(async () => entered, 'the real fixture owner holds admission');
      // Two real privacy transitions guarantee a new ready generation while
      // leaving the final corpus private/empty, including the earlier bad raw.
      await pool.query("UPDATE core.nodes SET name='Synthetic west' WHERE node_id LIKE 'AABB%'");
      await pool.query("UPDATE core.nodes SET name='Synthetic private 🚫' WHERE node_id LIKE 'AABB%'");
      const desired = (await pool.query('SELECT generation::text FROM ops.public_visibility_state WHERE singleton')).rows[0].generation;
      await convergePacketVisibility(pool, { apply: true, expectedGeneration: desired });
      const current = await readPublicResponseGeneration(query);
      assert.ok(current > beforeGeneration);
      running = refresh.runOnce(shutdown.signal);
      assert.equal(await running, 'deferred', 'busy child closes before the external owner releases');
      assert.equal(await fingerprint(), before, 'deferral preserves every published table and certificate');
      assert.equal((await regionActivity()).length, 0, 'the deferred child leaves no owned session');
      assert.equal(Number((await pool.query("SELECT COUNT(*)::int AS n FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND granted", [holderPid])).rows[0].n), 1,
        'the external owner still owns the shared claim');
      release();
      assert.equal(await held, undefined);
      running = refresh.runOnce(shutdown.signal);
      assert.equal(await running, 'rebuilt');
      assert.equal((await certificate()).visibility_generation, String(current));
      assert.equal(Number((await certificate()).scoped_packets), 0);
      assert.equal(await refresh.runOnce(shutdown.signal), 'fresh');
      assert.equal((await regionActivity()).length, 0);
    } finally {
      shutdown.abort(new Error('owned background deferral cleanup')); release(); await held; await running;
    }
  });

  await t.test('a private publisher refusal remains a real background failure', async () => {
    const before = await fingerprint();
    const publisher = await pool.connect();
    try {
      await publisher.query("SELECT pg_advisory_lock(hashtext('meshcore-region-snapshot-publish'))");
      await assert.rejects(runRegionSnapshotChild(new AbortController().signal, backgroundOptions), /REGION_SNAPSHOT_CHILD_FAILED.*PUBLISHER_BUSY/s);
      assert.equal(await fingerprint(), before);
      assert.equal((await regionActivity()).length, 0);
    } finally {
      try { assert.equal((await publisher.query("SELECT pg_advisory_unlock(hashtext('meshcore-region-snapshot-publish')) AS unlocked")).rows[0].unlocked, true); }
      finally { publisher.release(); }
    }
  });

  await t.test('cancelling the actual child at publication releases both same-session claims and rolls back', async () => {
    const before = await fingerprint();
    const blocker = await pool.connect();
    const shutdown = new AbortController();
    let running: Promise<unknown> | undefined;
    try {
      await blocker.query('BEGIN');
      await blocker.query('LOCK core.region_scope_stats IN SHARE MODE');
      const blockerPid = Number((await blocker.query('SELECT pg_backend_pid() AS pid')).rows[0].pid);
      const relationOid = Number((await pool.query("SELECT 'core.region_scope_stats'::regclass::oid AS oid")).rows[0].oid);
      const blockedPublishers = async () => (await pool.query<{ pid: number; claims: number }>(`
        SELECT DISTINCT activity.pid,
          (SELECT COUNT(*)::int FROM pg_locks owned
            WHERE owned.pid = activity.pid AND owned.locktype = 'advisory' AND owned.granted) AS claims
        FROM pg_stat_activity activity
        JOIN pg_locks waiting ON waiting.pid = activity.pid
        WHERE activity.datname = current_database() AND activity.application_name = 'meshcore-regions-rebuild'
          AND waiting.locktype = 'relation' AND NOT waiting.granted AND waiting.relation = $2::oid
          AND $1::integer = ANY(pg_blocking_pids(activity.pid))
      `, [blockerPid, relationOid])).rows;
      running = runRegionSnapshotChild(shutdown.signal, backgroundOptions).then(() => undefined, error => error);
      await waitFor(async () => (await blockedPublishers()).length === 1,
        'one actual child session reaches its owned publication relation barrier');
      const activity = await regionActivity();
      assert.ok(activity.length <= 2, 'the real child retains max2 physical clients');
      const publishing = await blockedPublishers();
      assert.equal(publishing.length, 1);
      assert.equal(publishing[0]!.claims, 2, 'publisher transaction and both claims share one physical session');
      const reason = new Error('owned region publication cancelled');
      shutdown.abort(reason);
      assert.equal(await running, reason, 'parent settles the real child before returning cancellation');
      await blocker.query('ROLLBACK');
      await waitFor(async () => (await regionActivity()).length === 0, 'child sessions and both claims are gone');
      assert.equal(await fingerprint(), before, 'cancelled publication never commits partial snapshot tables');
      await rebuildRegionParticipation();
      assert.equal((await certificate()).visibility_generation, String(await readPublicResponseGeneration(query)));
    } finally {
      shutdown.abort(new Error('owned region test cleanup'));
      try { await blocker.query('ROLLBACK'); }
      finally { blocker.release(); await running; }
    }
  });

  await t.test('an admitted background child keeps its deadline and rolls back both claims', async () => {
    const before = await fingerprint();
    const blocker = await pool.connect();
    let running: Promise<unknown> | undefined;
    try {
      await blocker.query('BEGIN');
      await blocker.query('LOCK core.region_scope_stats IN SHARE MODE');
      const blockerPid = Number((await blocker.query('SELECT pg_backend_pid() AS pid')).rows[0].pid);
      const relationOid = Number((await pool.query("SELECT 'core.region_scope_stats'::regclass::oid AS oid")).rows[0].oid);
      running = runRegionSnapshotChild(new AbortController().signal, { ...backgroundOptions, timeoutMs: 5_000 }).then(() => undefined, error => error);
      await waitFor(async () => (await pool.query(`SELECT EXISTS (
        SELECT 1 FROM pg_stat_activity activity JOIN pg_locks waiting ON waiting.pid=activity.pid
        WHERE activity.datname=current_database() AND activity.application_name='meshcore-regions-rebuild'
          AND waiting.locktype='relation' AND NOT waiting.granted AND waiting.relation=$2::oid
          AND $1::integer=ANY(pg_blocking_pids(activity.pid))) AS blocked`, [blockerPid, relationOid])).rows[0].blocked,
      'the admitted background child reaches the real publication barrier');
      const activity = await regionActivity();
      assert.ok(activity.length <= 2);
      assert.equal(activity.filter(row => row.claims === 2).length, 1);
      assert.match(String(await running), /REGION_SNAPSHOT_DEADLINE/);
      await blocker.query('ROLLBACK');
      await waitFor(async () => (await regionActivity()).length === 0,
        'the deadline settles the actual child and both claims after PostgreSQL observes disconnect');
      assert.equal(await fingerprint(), before);
    } finally {
      try { await blocker.query('ROLLBACK'); }
      finally { blocker.release(); await running; }
    }
    await rebuildRegionParticipation();
    assert.equal((await certificate()).visibility_generation, String(await readPublicResponseGeneration(query)));
  });

  await t.test('the child deadline still bounds an explicitly blocking manual rebuild', async () => {
    const before = await fingerprint();
    let entered = false, release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const holding = new AbortController();
    const held = withHeavyWorkAdmission({ pool, workload: 'chart-refresh:ukmesh', signal: holding.signal,
      task: async () => { entered = true; await gate; } }).then(() => undefined, error => error);
    let running: Promise<unknown> | undefined;
    try {
      await waitFor(async () => entered, 'the external chart owner acquires heavy admission');
      running = runRegionSnapshotChild(new AbortController().signal, { ...childOptions, timeoutMs: 5_000 }).then(() => undefined, error => error);
      await waitFor(async () => (await regionActivity()).length === 1, 'child waits on shared admission');
      assert.equal((await regionActivity())[0]!.claims, 0);
      const result = await running;
      assert.ok(result instanceof Error && /REGION_SNAPSHOT_DEADLINE/.test(result.message));
      await waitFor(async () => (await regionActivity()).length === 0, 'deadline settles child and its admission session');
      assert.equal(await fingerprint(), before);
    } finally {
      release(); holding.abort(new Error('owned admission holder cleanup')); await held; await running;
    }
    await rebuildRegionParticipation();
    assert.equal((await certificate()).visibility_generation, String(await readPublicResponseGeneration(query)));
  });
});
