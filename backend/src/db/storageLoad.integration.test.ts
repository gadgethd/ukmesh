/** An opt-in writer benchmark. Only use a dedicated loopback Timescale cluster. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { MeshCoreDecoder } from '@michaelhart/meshcore-decoder';
import pg from 'pg';
import { decodePacketCompat } from '../mqtt/decodePacket.js';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';
import { createDisposableDatabase } from './fixtures/disposableDatabase.js';
import { configurePacketBatch, persistEntriesCore, type PersistEntry, type QueryFn, type TransactionRunner } from './packetBatch.js';
import { buildPacketBatchInput } from './packetInput.js';
import { runPacketStore } from './packetStore.js';

const total = Number(process.env.TEST_STORAGE_OBSERVATIONS || 0);
const endpoint = process.env.TEST_INGEST_DATABASE_URL;
const batchSize = 50;
const baseline = 438265 / (23*3600);
const keyStore = MeshCoreDecoder.createKeyStore({ channelSecrets:[] });
const hex = (s: string) => createHash('sha256').update(s).digest('hex').toUpperCase();

function reception(i: number, start: number): PersistEntry {
  // 62 arrivals per five transmissions. Each has 12 or 13 distinct observers.
  const packet = Math.floor(i*5/62);
  const receiver = hex('receiver-' + (i%58));
  const width = i%10===0 ? 2 : 1;
  const hops = [receiver.slice(0,width*2),hex('relay-' + packet).slice(0,width*2)];
  const payload = '11AABB' + hex('msg-' + packet) + hex('body-' + packet);
  const rawHex = '15' + (width===2 ? '42':'02') + hops.join('') + payload;
  const uid = decodePacketCompat(rawHex,keyStore).canonicalPacketId;
  assert.ok(uid);
  const input = buildPacketBatchInput({
    rxNodeId:receiver, srcNodeId:hex('sender-' + (packet%107)), packetHash:uid,packetUid:uid,
    identityVersion:'wire-sha256-v1',identityProvenance:'meshcore-decoded-wire',packetType:5,routeType:1,
    topic:'meshcore/ZZZ/'+receiver+'/packets',network:'ukmesh',rawHex,rssi:-85-(i%20),snr:(i%15)-6,
    pathHashes:hops,pathHashSizeBytes:width,hopCount:2,
    // Include an observer-specific payload version on a minority of arrivals.
    payload:{ direction:'rx',type:'group',body:payload,meta:hex('meta-'+packet).repeat(4),
      ...(i%25===0 ? {observer:receiver} : {}) },
  });
  input.time = new Date(start+i);
  return {input,observationId:hex('stable-'+i).slice(0,32)};
}

test('measure both physical layouts through the actual ingest transaction', {
  skip: !total || !endpoint ? 'set TEST_INGEST_DATABASE_URL and TEST_STORAGE_OBSERVATIONS' : false,
  timeout: 3_600_000,
}, async t => {
  assert.ok(Number.isSafeInteger(total) && total >= 1000 && total <= 1_000_000 && total % batchSize===0);
  const start = Math.floor(Date.now()/86400000)*86400000 - 3600000;
  const measurements = [];
  for (const compact of [false,true]) {
    const fixture = await createDisposableDatabase(t,endpoint!,'storage_load');
    const pool = new pg.Pool({connectionString:fixture.url,options:POST_MOVE_SEARCH_PATH,max:2});
    fixture.addCleanup(() => pool.end());
    await bootstrapBaseSchemaFixture(pool);
    await pool.query(readFileSync(new URL('../../../scripts/bootstrap-main-runtime-grants.sql',import.meta.url),'utf8'));
    const client = await pool.connect();
    fixture.addCleanup(()=>client.release());
    const one = async (text: string,params?: unknown[]) => (await client.query(text,params)).rows[0];
    await client.query('SELECT alter_job(job_id,scheduled=>false) FROM timescaledb_information.jobs WHERE job_id>=1000');
    if (compact) {
      await runPacketStore(client,{mode:'cutover',backupId:'empty-fixture'});
      await runPacketStore(client,{mode:'path-indexes'});
      // Include the on-write invalidation and pending work index used by
      // the opt-in chart and fact jobs. Do not run background jobs here.
      await client.query('SELECT packet_store.enable_path_days()');
      await client.query(`CREATE INDEX multibyte_pending_keys_idx ON mesh.multibyte_path_facts(observation_id)
        WHERE decoded_node_ids IS NOT NULL AND array_ndims(decoded_node_ids)=1 AND array_lower(decoded_node_ids,1)=1`);
    }
    const query: QueryFn = (text,values,_signal,hint) => client.query({text,values,
      name:typeof hint==='string' ? hint : undefined});
    const transaction: TransactionRunner = async work => {
      await client.query('BEGIN');
      try {
        const result = await work(query);
        await client.query('COMMIT');
        return result;
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      }
    };
    configurePacketBatch(query,transaction);
    const elapsed = [];
    const { lsn } = await one('SELECT pg_current_wal_insert_lsn() AS lsn');
    await client.query('SET ROLE meshcore_ingest');
    const before = performance.now();
    for (let offset=0; offset<total; offset+=batchSize) {
      const batch = Array.from({length:batchSize},(_,j)=>reception(offset+j,start));
      const at = performance.now();
      const written = await persistEntriesCore(batch,query,true,transaction);
      elapsed.push(performance.now()-at);
      assert.equal(Number(written[0]?.inserted_count),batchSize);
    }
    const durationMs = Math.round(performance.now()-before);
    const replay = await persistEntriesCore(Array.from({length:batchSize},(_,i)=>reception(i,start)),query,true,transaction);
    assert.equal(Number(replay[0]?.inserted_count),0);
    await client.query('RESET ROLE');
    const wal = await one('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1) AS bytes',[lsn]);
    const packetTable = compact ? 'packet_store.packets' : 'mesh.packets';
    const size = await one(`SELECT hypertable_size($1::regclass) AS observations,
      hypertable_size('mesh.packet_paths') AS paths, pg_database_size(current_database()) AS database,
      (SELECT sum(pg_total_relation_size(('packet_store.'||name)::regclass))
        FROM unnest(ARRAY['nodes','topics','bodies','hash_aliases']) AS name) AS dictionaries,
      (SELECT count(*) FROM packet_store.bodies) AS bodies`,[packetTable]);
    const counts = await one(`SELECT count(*)::int AS receptions, count(DISTINCT packet_uid)::int AS uids,
      count(DISTINCT rx_node_id)::int AS receivers,count(DISTINCT (packet_uid,payload::text))::int AS versions,
      avg(pg_column_size(payload))::int AS payload_bytes,
      (SELECT count(*)::int FROM mesh.packet_paths) AS paths,
      (SELECT count(*)::int FROM mesh.multibyte_path_facts) AS facts,
      (SELECT count(*)::int FROM mesh.ingest_observation_ledger) AS ledger,
      (SELECT count(*)::int FROM mesh.ingest_observation_tombstones) AS guards,
      encode(sha256(string_agg(sha256(record_send(p)),''::bytea ORDER BY p.time)),'hex') AS digest
      FROM mesh.packets p`);
    for (const field of ['receptions','ledger','guards']) assert.equal(counts[field],total,field);
    for (const field of ['paths','facts']) assert.equal(counts[field],total/10,field);
    if (compact) assert.equal((await one('SELECT count(*) AS n FROM analytics.path_days')).n,'1');
    assert.equal(counts.receivers,58);
    assert.equal(counts.uids, Math.ceil(total*5/62));
    if (compact) assert.equal(Number(size.bodies),counts.versions);
    elapsed.sort((a,b)=>a-b);
    const rate = total*1000/durationMs;
    measurements.push({packetTable,batchSize,counts,walBytes:Number(wal.bytes),durationMs,rate,
      p95BatchMs:Math.round(elapsed[Math.ceil(elapsed.length*.95)-1]),target:baseline*10,
      packetBytes:Number(size.observations)+(compact ? Number(size.dictionaries) : 0),size});
    await fixture.dispose();
  }
  assert.deepEqual(measurements[0].counts,measurements[1].counts);
  console.log('STORAGE_MEASUREMENTS '+JSON.stringify(measurements));
  assert.ok(measurements[1].rate >= 10*baseline,'compact writer below 10x mean rate');
});
