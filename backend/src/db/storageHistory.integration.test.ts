import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';
import { RETENTION_TARGETS, deleteExpiredRows } from '../health/retention.js';
import { dailyPathTrendSql } from '../stats/pathTrend.js';
import { networkFilters } from '../platform/query/networkFilters.js';

const endpoint = process.env.TEST_INGEST_DATABASE_URL;
test('historical storage uses bounded, lossless maintenance on a migrated database', {
  skip: endpoint ? false : 'TEST_INGEST_DATABASE_URL on owned loopback required', timeout: 120_000,
}, async t => {
  const fixture = await createDisposableDatabase(t,endpoint!,'storage_history');
  const pool = new pg.Pool({ connectionString:fixture.url, options:POST_MOVE_SEARCH_PATH, max:3 });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  await pool.query(readFileSync(new URL('../../../scripts/bootstrap-main-runtime-grants.sql', import.meta.url),'utf8'));
  const client = await pool.connect();
  fixture.addCleanup(() => client.release());
  const sql = (text: string, params?: unknown[]) => client.query(text,params);
  const one = async (text: string, params?: unknown[]) => (await sql(text,params)).rows[0];
  await sql('SELECT alter_job(job_id,scheduled=>false) FROM timescaledb_information.jobs WHERE job_id>=1000');

  await t.test('online index setup waits out a writer beyond the normal DDL budget', async () => {
    const { pid } = await one('SELECT pg_backend_pid() AS pid');
    await sql('BEGIN');
    await sql('LOCK TABLE core.owner_packet_share_deliveries IN ROW EXCLUSIVE MODE');
    const result = promisify(execFile)(process.execPath, [
      '--import', 'tsx', fileURLToPath(new URL('../tools/compactHistory.ts', import.meta.url)),
      'deliveries', 'pack', '--approve=pack-deliveries',
    ], {
      env: { ...process.env, DATABASE_URL: fixture.url, MESHCORE_MIGRATE_DATABASE_URL: fixture.url },
      timeout: 45_000,
    }).then(({ stdout }) => ({ stdout }), (error: unknown) => ({ error }));
    let blocked = false;
    try {
      const deadline = Date.now() + 20_000;
      while (Date.now() < deadline) {
        const waiters = await pool.query(`SELECT 1 FROM pg_stat_activity
          WHERE datname=current_database() AND application_name='ukmesh-history-maintenance'
            AND $1::int=ANY(pg_blocking_pids(pid))`, [pid]);
        if (waiters.rowCount) { blocked = true; break; }
        await delay(100);
      }
      if (blocked) await delay(5500);
    } finally {
      await sql('ROLLBACK');
    }
    const outcome = await result;
    if ('error' in outcome) throw outcome.error;
    assert.ok(blocked, 'expected concurrent setup to wait for the old writer');
    assert.equal(JSON.parse(outcome.stdout).pending, 0);
    assert.equal((await one(`SELECT count(*) AS valid FROM pg_index WHERE indisvalid AND indisready
      AND indexrelid IN ('core.share_delivery_pending_review_idx'::regclass,'core.share_delivery_ref_idx'::regclass)`)).valid,'2');
  });

  await t.test('a hot ledger does not take the writer lock and cold batches retain their UUID fence', async () => {
    await sql(`INSERT INTO mesh.ingest_observation_ledger(observation_id,observed_at,packet_hash,network)
      VALUES (gen_random_uuid(),now(),'hot','ukmesh')`);
    await sql('BEGIN');
    await sql("SELECT pg_advisory_xact_lock(hashtext('meshcore:packet-batch-writer'))");
    try {
      await pool.query("SET lock_timeout='1s'");
      await pool.query('CALL public.compact_ingest_observation_ledger(NULL,NULL)');
    } finally {
      await sql('ROLLBACK');
    }
    await sql(`INSERT INTO mesh.ingest_observation_ledger(observation_id,observed_at,packet_hash,network,created_at)
      SELECT gen_random_uuid(),now(),i::text,'ukmesh',now()-interval '61 days' FROM generate_series(1,5001) i`);
    const history = `SELECT count(*) AS n,sha256(string_agg(sha256(record_send(h)),''::bytea ORDER BY seq)) AS digest
      FROM mesh.ingest_observation_history h`;
    const before = await one(history);
    await sql('CALL public.compact_ingest_observation_ledger(NULL,NULL)');
    assert.equal((await one('SELECT count(*) AS n FROM mesh.ingest_observation_archive')).n,'4999');
    await sql('CALL public.compact_ingest_observation_ledger(NULL,NULL)');
    assert.equal((await one('SELECT count(*) AS n FROM mesh.ingest_observation_ledger')).n,'1');
    assert.equal((await one('SELECT count(*) AS n FROM mesh.ingest_observation_tombstones')).n,'5002');
    assert.equal((await sql(`INSERT INTO mesh.ingest_observation_ledger(observation_id,observed_at,packet_hash,network)
      SELECT observation_id,now(),packet_hash,network FROM mesh.ingest_observation_archive LIMIT 1`)).rowCount,0);
    assert.deepEqual(await one(history),before);
  });

  await t.test('equal completion times respect the link job batch bound and the 180-day replay horizon',async () => {
    const target = RETENTION_TARGETS.find(x=>x.table==='link_job_commits')!;
    await sql(`INSERT INTO ops.link_job_commits(job_id,job_type,payload_hash,completed_at)
      SELECT i::text,'observe','hash',now()-make_interval(days=>CASE WHEN i=4 THEN 179 ELSE 181 END)
      FROM generate_series(1,4) i`);
    await sql('SET ROLE meshcore_worker');
    await deleteExpiredRows({...target,batchSize:2},sql);
    assert.equal((await one('SELECT count(*) AS n FROM ops.link_job_commits')).n,'2');
    await deleteExpiredRows(target,sql);
    assert.deepEqual((await sql('SELECT job_id FROM ops.link_job_commits')).rows,[{job_id:'4'}]);
    await sql('RESET ROLE');
  });

  await t.test('one-day neighbour compression preserves late and original observations',async () => {
    assert.equal((await one(`SELECT config->>'compress_after' AS age FROM timescaledb_information.jobs
      WHERE hypertable_name='node_neighbor_samples' AND proc_name='policy_compression'`)).age,'1 day');
    const insert = `INSERT INTO core.node_neighbor_samples(node_id,time,neighbors)
      VALUES ('node',date_trunc('day',now()) - interval '3 days',$1::jsonb)`;
    await sql(insert,['[{"snr":2.25}]']);
    await sql("SELECT compress_chunk(chunk) FROM show_chunks('core.node_neighbor_samples') chunk");
    await sql(insert,['[{"snr":4.5}]']);
    assert.deepEqual((await sql('SELECT neighbors FROM core.node_neighbor_samples ORDER BY neighbors')).rows,
      [{ neighbors:[{ snr:2.25 }] },{ neighbors:[{ snr:4.5 }] }]);
  });

  await t.test('numeric node arrays preserve repeated, missing and unknown nodes and refresh cleanly',async () => {
    const paths = ['A'.repeat(64),null,'unknown','A'.repeat(64)];
    const { observation_id } = await one(`INSERT INTO mesh.multibyte_path_facts
      (observation_id,observed_at,packet_hash,network,topic,path_hashes,path_hash_size_bytes,
       visibility_ok,is_private,visibility_generation,fully_decoded,decoded_hops,decoded_path,decoded_node_ids)
       VALUES (gen_random_uuid(),now(),'sample','ukmesh','test',ARRAY['AAAA','BBBB'],2,
        true,false,1,true,4,'A to A',$1) RETURNING observation_id`,[paths]);
    await assert.rejects(sql('SELECT packet_store.pack_path_facts(5001)'),/batch size/);
    await sql(`CALL packet_store.compact_history(NULL,'{"facts":true}')`);
    assert.deepEqual(await one('SELECT decoded_node_ids,decoded_node_keys FROM mesh.multibyte_path_facts'),
      { decoded_node_ids:null,decoded_node_keys:[1,null,2,1] });
    assert.equal((await one('SELECT packet_store.pack_path_facts(1) AS n')).n,0);
    await sql('SET ROLE meshcore_worker');
    assert.deepEqual((await one('SELECT * FROM analytics.decoded_multibyte_paths WHERE observation_id=$1',[observation_id]))
      .decoded_node_ids,paths);
    await sql(`UPDATE mesh.multibyte_path_facts SET decoded_node_ids=ARRAY['new','first'],visibility_generation=2`);
    assert.equal((await one('SELECT decoded_node_keys FROM mesh.multibyte_path_facts')).decoded_node_keys,null);
    await sql('RESET ROLE');
    assert.equal((await one('SELECT packet_store.pack_path_facts(1) AS n')).n,1);
    await sql(`UPDATE mesh.multibyte_path_facts SET fully_decoded=false,decoded_hops=NULL,decoded_path=NULL`);
    assert.equal((await one('SELECT decoded_node_ids FROM analytics.decoded_multibyte_paths')).decoded_node_ids,null);
  });

  await t.test('daily path analytics respect UTC edges, late arrivals and the privacy fence',async () => {
    await sql('TRUNCATE mesh.multibyte_path_facts');
    await sql('SELECT packet_store.enable_path_days()');
    await sql('SELECT packet_store.enable_path_days()');
    const { generation } = await one('SELECT generation FROM ops.public_visibility_state WHERE singleton');
    await sql('UPDATE ops.packet_visibility_materialization_state SET visibility_generation=$1',[generation]);
    const end = '2026-10-27T12:00:00.000Z';
    const filters = networkFilters('ukmesh');
    const trend = async () => (await sql(dailyPathTrendSql('ukmesh',filters),[...filters.params,end,generation]))
      .rows.map(row=>Number(row.multibyte_count));
    const insert = `INSERT INTO mesh.multibyte_path_facts
      (observation_id,observed_at,packet_hash,network,topic,path_hashes,path_hash_size_bytes,
       visibility_ok,is_private,visibility_generation,fully_decoded,rx_node_id)
       SELECT gen_random_uuid(),observed::timestamptz,'h',net,topic,ARRAY['AAAA','BBBB'],2,
        true,false,$1,false,repeat('A',64) FROM (VALUES
          ('2026-10-20 11:59Z','ukmesh','a'),('2026-10-20 12:00Z','ukmesh','a'),
          ('2026-10-25 01:30Z','teesside','b'),('2026-10-25 22:30Z','ukmesh','a'),
          ('2026-10-25 15:30Z','ukmesh','meshcore-test/abc'),('2026-10-25 14:00Z','test','c'),
          ('2026-10-27 11:59Z','northeast','d'),('2026-10-27 12:00Z','ukmesh','e')
       ) z(observed,net,topic)`;
    await sql(insert,[generation]);
    const raw = await trend();
    assert.deepEqual(raw,[1,0,0,0,0,2,0,1]);
    for (let i=0;i<3;i++) assert.equal((await one('SELECT packet_store.refresh_path_day() AS n')).n,1);
    assert.equal((await one('SELECT packet_store.refresh_path_day() AS n')).n,0);
    await sql('SET ROLE meshcore_worker');
    assert.deepEqual(await trend(),raw);
    await assert.rejects(sql('SELECT * FROM analytics.path_days'),/permission denied/);
    await sql('RESET ROLE');
    // A late backfill invalidates the day in the same statement.
    await sql(insert,[generation]);
    assert.equal((await one('SELECT count(*) AS n FROM analytics.visible_path_days')).n,'0');
    assert.deepEqual(await trend(),raw.map(n=>n*2));
    for (let i=0;i<3;i++) await sql('SELECT packet_store.refresh_path_day()');
    await sql(`INSERT INTO ops.privacy_rematerialization_queue(node_id,network,target)
      VALUES (repeat('A',64),'ukmesh','packets')`);
    assert.equal((await one('SELECT count(*) AS n FROM analytics.visible_path_days')).n,'0');
    assert.deepEqual(await trend(),raw.map(()=>0));
    await sql('DELETE FROM ops.privacy_rematerialization_queue');
    await sql('UPDATE mesh.multibyte_path_facts SET is_private=true');
    assert.deepEqual(await trend(),raw.map(()=>0));
    await sql('TRUNCATE mesh.multibyte_path_facts');
    assert.equal((await one('SELECT count(*) AS n FROM analytics.path_days')).n,'0');
  });

  await t.test('terminal sharing keeps identities, pending claims, retries and exact deletion bounds',async () => {
    await sql(`INSERT INTO core.owner_packet_share_destinations(destination_id,display_name)
               VALUES ('dst1','one'),('dst2','two'),('dst3','three')`);
    await sql(`INSERT INTO core.owner_packet_share_deliveries(owner_username,node_id,destination_id,event_key,
        packet_hash,source_topic,destination_topic,payload,status,created_at)
      SELECT CASE WHEN i=4 THEN 'other' ELSE 'owner' END,repeat('A',64),'dst'||(1+(i-1)%3),'event-'||i,
        'hash','source','topic-'||i, CASE WHEN i=5 THEN '{"n":1.00}'::jsonb ELSE '{"n":1.0}'::jsonb END,
        (ARRAY['succeeded','dead_lettered','succeeded','succeeded','succeeded','pending','failed','delivering'])[i],
        now()-interval '31 days' FROM generate_series(1,8) i`);
    const history = 'SELECT event_key, payload::text, status FROM core.owner_packet_share_delivery_history ORDER BY id';
    const original = (await sql(history)).rows;
    assert.equal((await one('SELECT packet_store.pack_deliveries(10) AS n')).n,5);
    assert.equal((await one('SELECT packet_store.pack_deliveries(10) AS n')).n,0);
    assert.deepEqual((await sql(history)).rows,original);
    assert.equal((await one('SELECT remaining FROM packet_store.delivery_payloads')).remaining,3);
    assert.equal((await one('SELECT count(*) AS n FROM core.owner_packet_share_deliveries WHERE payload IS NULL')).n,'3');
    await sql('SET ROLE meshcore_worker');
    assert.deepEqual((await sql(history)).rows,original);
    await assert.rejects(sql('SELECT * FROM packet_store.delivery_payloads'),/permission denied/);
    await sql('RESET ROLE');
    await sql(`UPDATE core.owner_packet_share_deliveries SET status='failed' WHERE event_key='event-2'`);
    assert.equal((await one(`SELECT payload::text FROM core.owner_packet_share_deliveries WHERE event_key='event-2'`)).payload,
      original[1].payload);
    assert.equal((await one('SELECT remaining FROM packet_store.delivery_payloads')).remaining,2);
    await sql('SET ROLE meshcore_worker');
    const target = RETENTION_TARGETS.find(x=>x.table==='owner_packet_share_deliveries')!;
    await deleteExpiredRows({ ...target,batchSize:1 },sql);
    assert.equal((await one('SELECT count(*) AS n FROM core.owner_packet_share_deliveries')).n,'7');
    await deleteExpiredRows(target,sql);
    assert.deepEqual((await sql('SELECT status FROM core.owner_packet_share_deliveries ORDER BY id')).rows.map(r=>r.status),
      ['failed','pending','failed','delivering']);
    await sql('RESET ROLE');
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.delivery_payloads')).n,'0');
  });
});
