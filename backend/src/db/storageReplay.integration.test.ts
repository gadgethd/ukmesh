/** Destructive benchmark restricted to a disposable, restored pair. No MQTT,
 * network forwarding or owner side effects. Run after all restore proofs. */
import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import { assertLocalDatabaseUrl } from '../tools/sampleData.js';
import { configurePacketBatch, persistEntriesCore, type PacketBatchInput, type QueryFn, type TransactionRunner } from './packetBatch.js';
import { POST_MOVE_SEARCH_PATH } from './fixtures/baseSchema.js';

const url = process.env.TEST_STORAGE_REPLAY_DATABASE_URL;
const total = Number(process.env.TEST_STORAGE_OBSERVATIONS ?? 62000);
const batchSize = 50;
const target = 438265 / (23 * 3600) * 10;
const end = new Date(process.env.TEST_STORAGE_REPLAY_AT ?? '');
const fields = `packet_hash,packet_uid,identity_version,identity_provenance,rx_node_id,src_node_id,
  topic,topic_prefix,iata,packet_type,route_type,hop_count,rssi,snr,payload,companion_sender,raw_hex,
  advert_count,path_hashes,path_hash_size_bytes,network,transport_codes,region_scope,frame_dest_hash,
  frame_source_hash,frame_sender_public_key,frame_payload_version,frame_ciphertext_bytes`;

test('replay recorded Dev receptions through the ingest role on an isolated compact restore', {
  skip: url ? false : 'explicit disposable replay endpoint required', timeout: 3_600_000,
}, async () => {
  assertLocalDatabaseUrl(url!);
  const name = new URL(url!).pathname.slice(1);
  assert.ok(/^storage_restore_[a-z0-9_]{1,30}$/.test(name)
    && process.env.TEST_STORAGE_REPLAY_CONFIRM === name && Number.isFinite(end.getTime()),
    'confirm the disposable storage_restore_ database and choose a historical anchor');
  assert.ok(Number.isSafeInteger(total) && total >= 1000 && total <= 100000 && total % batchSize === 0);
  const client = new pg.Client({connectionString:url,options:POST_MOVE_SEARCH_PATH,
    application_name:'ukmesh-isolated-replay',statement_timeout:300000});
  const one = async (text:string, params?:unknown[]) => (await client.query(text,params)).rows[0];
  try {
    await client.connect();
    const inventory = await one(`SELECT current_database() AS name,
      EXISTS (SELECT FROM packet_store.cutover) AS compact,
      EXISTS (SELECT FROM timescaledb_information.jobs WHERE scheduled) AS jobs,
      (SELECT count(*) FROM mesh.packets) AS existing`);
    assert.ok(inventory.name === name && inventory.compact && !inventory.jobs && Number(inventory.existing)>=total,
      'requires a restored compact database with all jobs paused');
    // Replay the stored values without decoding again. Only time and the
    // observation UUID change. Keep nullable frame metadata and JSONB scale.
    await client.query(`CREATE TEMP TABLE replay_source AS
      WITH sample AS MATERIALIZED (
        SELECT time,observation_id,${fields} FROM mesh.packets
        WHERE time > $1::timestamptz - interval '24 hours' AND time <= $1
          AND raw_hex IS NOT NULL AND observation_id IS NOT NULL
        ORDER BY time DESC,observation_id DESC LIMIT $2
      ), numbered AS (
        SELECT row_number() OVER(ORDER BY time, observation_id) AS n,${fields} FROM sample
      )
      SELECT n,gen_random_uuid() AS observation_id,
        (SELECT date_trunc('milliseconds',max(time)) FROM mesh.packets)+n*interval '1 millisecond' AS time,
        ${fields} FROM numbered`,[end,total]);
    await client.query(`CREATE UNIQUE INDEX ON pg_temp.replay_source(n);
      GRANT SELECT ON pg_temp.replay_source TO meshcore_ingest;
      ANALYZE pg_temp.replay_source`);
    const source = await one(`SELECT count(*)::int AS n,count(DISTINCT packet_uid)::int AS uids,
      count(DISTINCT rx_node_id)::int AS receivers,
      count(*) FILTER(WHERE path_hashes IS NOT NULL AND path_hash_size_bytes>1)::int AS paths
      FROM pg_temp.replay_source`);
    assert.equal(source.n,total);
    const query: QueryFn = (text,values,_signal,hint) => client.query({text,values,
      name:typeof hint==='string' ? hint : undefined});
    const transaction: TransactionRunner = async work => {
      await client.query('BEGIN');
      try {
        const result=await work(query);
        await client.query('COMMIT');
        return result;
      } catch (error) {
        await client.query('ROLLBACK');
        throw error;
      }
    };
    configurePacketBatch(query,transaction);
    await client.query('SET ROLE meshcore_ingest');
    const elapsed: number[] = [];
    const started = performance.now();
    for (let offset = 0; offset < total; offset += batchSize) {
      const page = await client.query<PacketBatchInput & {observationId:string}>(`
        SELECT observation_id AS "observationId",time,packet_hash AS "packetHash",encode(packet_uid,'hex') AS "packetUid",
          identity_version AS "identityVersion",identity_provenance AS "identityProvenance",rx_node_id AS "rxNodeId",
          src_node_id AS "srcNodeId",topic,topic_prefix AS "topicPrefix",iata,packet_type AS "packetType",
          route_type AS "routeType",hop_count AS "hopCount",rssi,snr,payload::text AS "payloadJson",
          companion_sender AS "companionSender",raw_hex AS "rawHex",advert_count AS "advertCount",path_hashes AS "pathHashes",
          path_hash_size_bytes AS "pathHashSizeBytes",network,transport_codes AS "transportCodes",region_scope AS "regionScope",
          frame_dest_hash AS "frameDestHash",frame_source_hash AS "frameSourceHash",frame_sender_public_key AS "frameSenderPublicKey",
          frame_payload_version AS "framePayloadVersion",frame_ciphertext_bytes AS "frameCiphertextBytes"
        FROM pg_temp.replay_source WHERE n>$1 ORDER BY n LIMIT $2`,[offset,batchSize]);
      const batch = page.rows.map(({observationId,...input})=>({observationId,input}));
      const at = performance.now();
      const result = await persistEntriesCore(batch,query,true,transaction);
      elapsed.push(performance.now()-at);
      assert.equal(Number(result[0]?.inserted_count),batchSize);
      if (!offset) {
        const retry = await persistEntriesCore(batch,query,true,transaction);
        assert.equal(Number(retry[0]?.inserted_count),0);
      }
    }
    const durationMs = Math.round(performance.now()-started);
    await client.query('RESET ROLE');
    const counts = await one(`WITH bounds AS (SELECT min(time) AS first,max(time) AS last FROM pg_temp.replay_source),
      received AS MATERIALIZED (
        SELECT time,observation_id,${fields} FROM mesh.packets
        WHERE time BETWEEN (SELECT first FROM bounds) AND (SELECT last FROM bounds)
      )
      SELECT (SELECT count(*) FROM received)::int AS written,
        (SELECT count(*) FROM pg_temp.replay_source s JOIN mesh.ingest_observation_ledger USING(observation_id))::int AS ledger,
        (SELECT count(*) FROM pg_temp.replay_source s JOIN mesh.ingest_observation_tombstones USING(observation_id))::int AS guards,
        (SELECT count(*) FROM pg_temp.replay_source s JOIN mesh.packet_paths USING(time,observation_id))::int AS paths,
        (SELECT count(*) FROM pg_temp.replay_source s JOIN mesh.multibyte_path_facts USING(observation_id))::int AS facts,
        NOT EXISTS (SELECT record_send(q) FROM (SELECT time,observation_id,${fields} FROM pg_temp.replay_source) q
          EXCEPT ALL SELECT record_send(r) FROM received r) AS identical`);
    assert.deepEqual(counts,{written:total,ledger:total,guards:total,paths:source.paths,facts:source.paths,identical:true});
    elapsed.sort((a,b)=>a-b);
    const rate=total*1000/durationMs;
    console.log('RESTORED_REPLAY '+JSON.stringify({existing:Number(inventory.existing),end,source,counts,batchSize,durationMs,
      target,rate,p95BatchMs:Math.round(elapsed[Math.ceil(elapsed.length*.95)-1])}));
    assert.ok(rate>=target,'below 10x mean observer load');
  } catch (error) {
    if (error instanceof pg.DatabaseError) throw new Error('isolated replay database error '+error.code);
    throw error;
  } finally {
    configurePacketBatch(null);
    await client.end();
  }
});
