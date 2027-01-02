import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';
import { compressionPolicy } from './dataLifecycle.js';
import { reconcileCompression } from './compression.js';
import { runPacketStore } from './packetStore.js';
import { buildPacketBatchInput } from './packetInput.js';
import { packetAlreadyPersisted, timedReceptionId } from './observationIdentity.js';
import { configurePacketBatch, persistEntriesCore, type QueryFn } from './packetBatch.js';
import { processNextPrivacyRematerialization } from '../workers/privacy-rematerialization.js';
import { createHealthRepository } from '../health/repository.js';
import { getChannelMessageHistory } from '../repositories/packetReads.js';

const endpoint = process.env.TEST_INGEST_DATABASE_URL;
const skip = endpoint ? false : 'TEST_INGEST_DATABASE_URL on owned loopback required';

test('packet store migrates complete history, handles late and private writes and expires only unreferenced content',
  { skip, timeout: 180_000 }, async t => {
    const fixture = await createDisposableDatabase(t, endpoint!, 'storage');
    const pool = new pg.Pool({ connectionString:fixture.url, options:POST_MOVE_SEARCH_PATH, max:4 });
    fixture.addCleanup(() => pool.end());
    await bootstrapBaseSchemaFixture(pool);
    // Managed Dev revokes migration-time privileges before reapplying the
    // runtime allowlist. Exercise that boundary for the path readers.
    await pool.query(`REVOKE SELECT ON core.public_path_nodes, core.public_repeater_masks
      FROM meshcore_api, meshcore_worker`);
    await pool.query(readFileSync(new URL('../../../scripts/bootstrap-main-runtime-grants.sql',import.meta.url),'utf8'));
    const client = await pool.connect();
    fixture.addCleanup(() => client.release());
    const sql = (text: string, params?: unknown[]) => client.query(text, params);
    const one = async (text: string, params?: unknown[]) => (await sql(text,params)).rows[0];
    for (const role of ['meshcore_api', 'meshcore_worker']) {
      await sql('SET ROLE ' + role);
      await sql('SELECT count(*) FROM core.public_path_nodes');
      await sql('SELECT count(*) FROM core.public_repeater_masks');
      await sql('RESET ROLE');
    }
    await sql('SELECT alter_job(job_id,scheduled=>false) FROM timescaledb_information.jobs WHERE job_id>=1000');
    const oldJob = await one(`SELECT job_id FROM timescaledb_information.jobs WHERE hypertable_schema='mesh'
      AND hypertable_name='packets' AND proc_name='policy_compression'`);
    await sql(`SELECT alter_job(job_id,config=>config||'{"compress_after":"14 days"}'::jsonb,
       schedule_interval=>interval '9 hours') FROM timescaledb_information.jobs WHERE job_id=$1`,[oldJob.job_id]);
    await assert.rejects(reconcileCompression(client,compressionPolicy('packets'),'resume'), /review the compression policy/);
    const changed = await reconcileCompression(client,compressionPolicy('packets'));
    assert.equal(changed.previous,'14 days');
    assert.equal(changed.compress_after,'3 days');
    assert.equal(changed.job_id,oldJob.job_id);
    assert.equal(changed.scheduled,false);
    assert.equal((await reconcileCompression(client,compressionPolicy('packets'))).previous,'3 days');
    for (const op of ['resume','resume','pause'] as const) {
      const scheduled = await reconcileCompression(client,compressionPolicy('packets'),op);
      assert.equal(scheduled.job_id,oldJob.job_id);
      assert.equal(scheduled.scheduled,op==='resume');
      assert.equal(scheduled.compress_after,'3 days');
    }
    assert.equal((await one(`SELECT count(*) AS n FROM unnest(ARRAY[NULL,'','ab','CD','deAF','F','invalid','▶','1234']) v
      WHERE packet_store.unpack_hex(packet_store.pack_hex(v)) IS DISTINCT FROM v`)).n,'0');
    await sql(`INSERT INTO mesh.packets
      (time,observation_id,packet_hash,rx_node_id,src_node_id,topic,packet_uid,identity_version,packet_type,payload,
       raw_hex,path_hashes,path_hash_size_bytes,rssi,snr,network)
      SELECT date_trunc('day',now())-interval '11 days' + interval '0.123456 seconds',
        gen_random_uuid(),CASE WHEN i=3 THEN 'alias' ELSE repeat('AB',32) END,
        repeat(chr(64+i),64),NULL,'meshcore/LON/observer/'||i,
        CASE WHEN i=4 THEN NULL ELSE decode(repeat('ab',32),'hex') END,
        CASE WHEN i=5 THEN 'future' ELSE 'wire-sha256-v1' END,5,
        CASE WHEN i=3 THEN '{"direction":"tx"}'::jsonb ELSE '{"direction":"rx"}'::jsonb END,
        (ARRAY['AABB','ccb0','aAbb','','xx','D'])[i],ARRAY[lpad(i::text,4,'0')],2,-80-i,i,
        CASE WHEN i=6 THEN 'test' ELSE 'ukmesh' END
      FROM generate_series(1,6) i`);
    await sql(`INSERT INTO mesh.packets(time,packet_hash,topic,packet_type,packet_uid,identity_version,payload)
      VALUES (now()-interval '45 days','old','old',5,decode(repeat('cd',32),'hex'),'wire-sha256-v1','{"old":true}')`);
    await sql(`UPDATE mesh.packets SET observation_id=NULL WHERE packet_hash='old'`);
    await sql(`INSERT INTO mesh.packet_paths(time,packet_hash,topic,network,path_hashes,path_hash_size_bytes)
      SELECT time,packet_hash,topic,network,ARRAY['ABCD'],2 FROM mesh.packets WHERE packet_hash='old'`);
    await sql("SELECT compress_chunk(chunk) FROM show_chunks('mesh.packets') chunk");
    const original = (await sql('SELECT record_send(p) FROM mesh.packets p ORDER BY time,rx_node_id')).rows;
    const checkHashLookups = async () => {
      // An alias on the same UID must not match a canonical hash. A missing
      // UID with the right legacy spelling must match. Repeated input keys
      // cannot multiply observations.
      for (const hashes of [[], ['old'], ['alias'], ['AB'.repeat(32)], ['ab'.repeat(32)],
        ['alias','AB'.repeat(32),'alias',null,'old','aB','▶','']]) {
        const reference = await sql(`SELECT record_send(p) FROM mesh.packets p
          WHERE packet_hash=ANY($1::text[]) ORDER BY time,rx_node_id`,[hashes]);
        const lookup = await sql(`SELECT record_send(p) FROM mesh.packets_by_hash($1) p
          ORDER BY time,rx_node_id`,[hashes]);
        assert.deepEqual(lookup.rows, reference.rows);
      }
    };
    await checkHashLookups();
    await assert.rejects(sql(readFileSync(new URL('./schema/packet-store-cutover.sql',import.meta.url),'utf8')),
      /lock and verify/);
    await runPacketStore(client,{mode:'backfill'});
    await runPacketStore(client,{mode:'discard'});
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.packets')).n,'0');
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.hash_aliases')).n,'0');
    assert.equal((await one('SELECT count(*) AS n FROM mesh.packets')).n,'7');
    const first = await runPacketStore(client,{mode:'backfill'});
    assert.equal(first.processedWindows,1);
    assert.ok(first.next);
    const resumed = await runPacketStore(client,{mode:'backfill',maxWindows:100});
    assert.equal(resumed.checked,6);
    assert.equal((await runPacketStore(client,{mode:'backfill'})).processedWindows,0);
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.bodies')).n,'4');
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.packets WHERE inline_payload IS NOT NULL')).n,'2');
    // Same count but changed signal. Neither the checkpoint nor a UID match
    // may authorize a switch without another exact comparison.
    await sql('UPDATE packet_store.packets SET snr=0 WHERE snr=2');
    await assert.rejects(runPacketStore(client,{mode:'cutover',backupId:'fixture-01'}),/source differs/);
    await runPacketStore(client,{mode:'backfill',maxWindows:100,recheck:true});
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.hash_aliases')).n,'3');
    assert.equal((await one("SELECT count(*) AS n FROM mesh.packet_alias_keys WHERE fingerprint<>''::bytea")).n,'0');
    await sql("DELETE FROM packet_store.hash_aliases WHERE fingerprint=sha256(convert_to('old','UTF8'))");
    await assert.rejects(runPacketStore(client,{mode:'rehearse'}),/incomplete packet hash alias/);
    await runPacketStore(client,{mode:'backfill',maxWindows:100,recheck:true});
    await runPacketStore(client,{mode:'rehearse'});
    assert.equal((await one("SELECT relkind FROM pg_class WHERE oid='mesh.packets'::regclass")).relkind,'r');
    assert.equal((await runPacketStore(client,{mode:'cutover',backupId:'fixture-01'})).checked,7);
    assert.equal((await runPacketStore(client,{mode:'plan'})).active,true);
    await assert.rejects(runPacketStore(client,{mode:'discard'}),/cannot discard/);
    assert.equal((await runPacketStore(client,{mode:'verify'})).referencesChecked,7);
    assert.deepEqual((await sql('SELECT record_send(p) FROM mesh.packets p ORDER BY time,rx_node_id')).rows,original);
    assert.equal((await one('SELECT count(*) AS n FROM public.packets')).n,'7');
    assert.equal((await one('SELECT count(*) AS n FROM core.node_identity_packets')).n,'7');
    assert.deepEqual(await one(`SELECT scheduled,schedule_interval::text AS cadence,config->>'compress_after' AS age
      FROM timescaledb_information.jobs WHERE hypertable_schema='packet_store' AND proc_name='policy_compression'`),
    { scheduled:false,cadence:'09:00:00',age:'3 days' });
    assert.equal((await one(`SELECT count(*) AS n FROM timescaledb_information.jobs
      WHERE hypertable_name='packet_paths' AND proc_name='policy_retention'`)).n,'0');
    await sql("SELECT compress_chunk(chunk) FROM show_chunks('packet_store.packets') chunk");
    await sql('SET ROLE meshcore_api');
    assert.equal((await one('SELECT count(payload) AS n FROM mesh.packets WHERE raw_hex IS NOT NULL')).n,'6');
    await checkHashLookups();
    await assert.rejects(sql('SELECT * FROM packet_store.bodies'),/permission denied/);
    await assert.rejects(sql('SELECT * FROM packet_store.hash_aliases'),/permission denied/);
    await assert.rejects(sql('SELECT * FROM packet_store.lookup_packets'),/permission denied/);
    await assert.rejects(sql('DELETE FROM mesh.packets'),/permission denied/);
    await sql('RESET ROLE');

    const query: QueryFn = (text,params) => sql(text,params);
    const transaction = async <T>(work: (execute: QueryFn) => Promise<T>) => {
      await sql('BEGIN');
      try {
        const result = await work(query);
        await sql('COMMIT');
        return result;
      } catch (error) {
        await sql('ROLLBACK');
        throw error;
      }
    };
    configurePacketBatch(query,transaction);
    const receiver = '0F'.repeat(32);
    const input = buildPacketBatchInput({ rxNodeId:receiver,packetHash:'AB'.repeat(32),
      packetUid:'ab'.repeat(32),identityVersion:'wire-sha256-v1',packetType:5,routeType:1,
      topic:'meshcore/ZZZ/late/packets',rawHex:'aabC',pathHashes:['DEAD'],pathHashSizeBytes:2,
      hopCount:1,payload:{direction:'rx'},network:'ukmesh',rssi:-94,snr:2 });
    input.time = new Date(Date.now()-11*86400000);
    const receipt = (timestamp: number) => timedReceptionId(input.topic,input.network,timestamp,
      Buffer.from(JSON.stringify({ timestamp, raw:input.rawHex })))!;
    const entry = { input,observationId:receipt(1) };
    await sql('SET ROLE meshcore_ingest');
    const identity = { ...input, direction:'rx' as const, receptionId:entry.observationId };
    assert.equal(await packetAlreadyPersisted(sql,identity),false);
    assert.equal((await persistEntriesCore([entry],query,false,transaction))[0]?.already_persisted,false);
    assert.equal(await packetAlreadyPersisted(sql,identity),true);
    assert.equal(await packetAlreadyPersisted(sql,{...identity,receptionId:receipt(2)}),false);
    assert.equal((await persistEntriesCore([{...entry,input:{...input,time:new Date()}}],query,false,transaction))[0]?.already_persisted,true);
    assert.equal((await persistEntriesCore([entry],query,true,transaction))[0]?.already_persisted,true);
    assert.equal((await one('SELECT count(*) AS n FROM mesh.packets_by_hash(ARRAY[$1::text]) WHERE observation_id=$2',
      [input.packetHash,entry.observationId])).n,'1');
    await sql('RESET ROLE');
    for (const name of ['mesh.packets','mesh.packet_paths','mesh.ingest_observation_ledger','mesh.multibyte_path_facts']) {
      assert.equal((await one(`SELECT count(*) AS n FROM ${name} WHERE observation_id=$1`,[entry.observationId])).n,'1',name);
    }
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.bodies')).n,'4');
    await sql(`INSERT INTO mesh.packets(packet_hash,packet_type,payload,topic) VALUES
      ('private',4,'{"appData":{"name":"🚫"}}','test')`);
    assert.deepEqual(await one("SELECT is_private,visibility_ok FROM mesh.packets WHERE packet_hash='private'"),
      { is_private:true,visibility_ok:false });
    await sql("SELECT compress_chunk(chunk) FROM show_chunks('mesh.packet_paths') chunk");
    assert.equal((await runPacketStore(client,{mode:'path-indexes'})).applied,true);
    assert.equal((await runPacketStore(client,{mode:'path-indexes'})).applied,false);
    assert.equal((await runPacketStore(client,{mode:'path-residuals'})).reclaimedBytes,0);
    // Two upstream receptions may have identical timing and topic while
    // reporting different routes. Each needs a path, a replay needs none.
    const alternate = {input:{...input,pathHashes:['CAFE'],rssi:-99},observationId:randomUUID()};
    await sql('SET ROLE meshcore_ingest');
    await persistEntriesCore([entry,alternate],query,true,transaction);
    await persistEntriesCore([alternate],query,true,transaction);
    await sql('RESET ROLE');
    assert.deepEqual((await sql(`SELECT path_hashes,rssi FROM mesh.packet_paths
      WHERE observation_id=ANY($1::uuid[]) ORDER BY rssi`,[[entry.observationId,alternate.observationId]])).rows,
      [{path_hashes:['CAFE'],rssi:-99},{path_hashes:['DEAD'],rssi:-94}]);
    assert.equal((await sql(`INSERT INTO mesh.packet_paths(time,packet_hash,network,topic,rx_node_id,observation_id)
      SELECT now(),'missing-receiver','ukmesh','same',NULL,gen_random_uuid() FROM generate_series(1,2)
      ON CONFLICT DO NOTHING RETURNING 1`)).rowCount,1);
    await sql("UPDATE core.nodes SET name='test 🚫',last_mqtt_observer_seen_at=NULL WHERE node_id=$1",[receiver]);
    const worker = new pg.Pool({connectionString:fixture.url, options:POST_MOVE_SEARCH_PATH+' -c role=meshcore_worker',max:3});
    fixture.addCleanup(() => worker.end());
    assert.equal((await worker.query('SELECT current_user')).rows[0].current_user, 'meshcore_worker');
    const health = createHealthRepository((text,params) => worker.query(text,params));
    const capacity = (await health.loadCoreCapacity()).rows.find(c=>c.table_name==='packets');
    assert.ok(Number(capacity?.chunk_count)>0);
    assert.ok(Number(capacity?.total_bytes)>Number((await one("SELECT hypertable_size('packet_store.packets') AS n")).n));
    assert.ok(Number((await health.loadPacketPathCapacity()).rows[0]?.total_bytes)>0);
    while (await processNextPrivacyRematerialization(worker,{chunkPauseMs:0})) { /* drain fixture */ }
    for (const table of ['mesh.packets','mesh.packet_paths']) {
      assert.deepEqual(await one(`SELECT is_private,visibility_ok FROM ${table} WHERE observation_id=$1`,[entry.observationId]),
        { is_private:true,visibility_ok:false },table);
    }
    await sql('SET ROLE meshcore_worker');
    await sql("SELECT ops.prune_expired_hypertable('mesh.packets',interval '30 days')");
    await assert.rejects(sql("SELECT ops.prune_expired_hypertable('mesh.packet_paths',interval '30 days')"),/Unsupported/);
    await sql('RESET ROLE');
    assert.equal((await one("SELECT count(*) AS n FROM mesh.packets WHERE packet_hash='old'")).n,'0');
    assert.equal((await one('SELECT count(*) AS n FROM packet_store.bodies')).n,'3');
    assert.equal((await one("SELECT count(*) AS n FROM packet_store.hash_aliases WHERE fingerprint=sha256(convert_to('old','UTF8'))")).n,'0');
    assert.equal((await one("SELECT count(*) AS n FROM mesh.packet_paths WHERE packet_hash='old'")).n,'1');
    await sql(`INSERT INTO mesh.packets(observation_id,packet_hash,packet_uid,identity_version,packet_type,payload,topic)
      VALUES (gen_random_uuid(),'scale',decode(repeat('cd',32),'hex'),'wire-sha256-v1',5,'{"n":1.0}','test')`);
    await sql(`UPDATE mesh.packets SET payload='{"n":1.00}' WHERE packet_hash='scale'`);
    assert.equal((await one("SELECT payload::text AS body FROM mesh.packets WHERE packet_hash='scale'")).body,'{"n": 1.00}');

    await t.test('channel history uses only public aliases after the physical switch', async () => {
      const uid = 'D3'.repeat(32);
      const alias = 'E4'.repeat(32);
      const reader: QueryFn = (text, params) => client.query(text, params);
      await sql(`INSERT INTO mesh.packets(time,observation_id,packet_hash,packet_uid,identity_version,rx_node_id,
          packet_type,payload,topic,network,path_hashes,path_hash_size_bytes,hop_count,route_type)
        SELECT now()-age,gen_random_uuid(),hash,decode($1,'hex'),'wire-sha256-v1',repeat('82',32),
          5,'{"_summary":"[encrypted]"}','meshcore/ZZZ/channel/packets','ukmesh',ARRAY['32'],1,1,1
        FROM (VALUES ($1::text, interval '1 minute'),($2::text,interval '2 minutes')) v(hash,age)`,[uid,alias]);
      await sql(`INSERT INTO mesh.packet_decryptions(packet_hash,decrypted,summary)
        VALUES ($1,'{}','[test] public sibling')`,[alias]);
      const history = async () => {
        await sql('SET ROLE meshcore_api');
        try {
          return await getChannelMessageHistory('test',10,'ukmesh',undefined,reader);
        } finally {
          await sql('RESET ROLE');
        }
      };
      assert.equal((await history()).find(row=>row.packet_hash===uid)?.summary,'[test] public sibling');
      await sql('UPDATE mesh.packets SET is_private=true,visibility_ok=false WHERE packet_hash=$1',[alias]);
      assert.ok(!(await history()).some(row=>row.packet_hash===uid || row.packet_hash===alias));
    });
  });
