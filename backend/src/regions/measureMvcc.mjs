import assert from 'node:assert/strict';
import pg from 'pg';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.ts';
import { reactivateHistoricPathNodes } from '../repositories/pathEvidence.ts';
import { assertLocalDatabaseUrl } from '../tools/sampleData.ts';

// Diagnostic branch only. The hosted runner owns this newly created database.
const endpoint=process.env.TEST_SAMPLE_DATABASE_URL;
assertLocalDatabaseUrl(endpoint);
assert.equal(process.env.GITHUB_ACTIONS, 'true');
const name=`region_mvcc_${process.pid}_${Date.now()}`;
const admin=new pg.Client({connectionString:endpoint});await admin.connect();
await admin.query(`CREATE DATABASE ${name}`);
const url=new URL(endpoint);url.pathname='/'+name;
const pool=new pg.Pool({connectionString:url.href,options:POST_MOVE_SEARCH_PATH,max:4});
const a='AABB'+'2'.repeat(60), b='CCDD'+'3'.repeat(60), observer='0102'+'1'.repeat(60);
let tick=0;const at=()=>new Date(1800000000000+(++tick));
try{
 await bootstrapBaseSchemaFixture(pool);
 const w=await pool.connect(),r=await pool.connect();
 try{
  await w.query('BEGIN'); await w.query('SET LOCAL session_replication_role=replica');
  await w.query("INSERT INTO core.nodes(node_id,role,network,lat,lon) SELECT 'FF'||lpad(to_hex(i),62,'0'),2,'ukmesh',1,1 FROM generate_series(1,4096)i");
  await w.query("INSERT INTO core.nodes(node_id,role,network,lat,lon) SELECT id,2,'ukmesh',1,1 FROM unnest($1::text[]) id",[[a,b,observer]]);
  await w.query('COMMIT');
  const measure=async(mode,round)=>{
   let plan;
   const seenAt=at();
   await reactivateHistoricPathNodes(async(sql,params)=>{plan=(await w.query('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,params)).rows[0]['QUERY PLAN'][0]; return {rows:[]};},{pathHashes:['AABB','CCDD'],sizeBytes:2,routeType:1,network:'ukmesh',seenAt});
   assert.equal(plan.Plan['Actual Rows'],2);
   const xmin=(await w.query('SELECT backend_xmin IS NOT NULL AS held FROM pg_stat_activity WHERE pid=$1',[r.processID])).rows[0].held;
   const resolve=(await w.query("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT * FROM public.meshcore_decode_multibyte_path($1,2,2,ARRAY['AABB','CCDD'])",[observer])).rows[0]['QUERY PLAN'][0];
   console.log('REGION_MVCC '+JSON.stringify({mode,round,xmin,hintHits:plan.Plan['Shared Hit Blocks'],hintMs:plan['Execution Time'],decodeHits:resolve.Plan['Shared Hit Blocks'],decodeMs:resolve['Execution Time']}));
  };
  for (const mode of ['unheld','held']) {
   await w.query('VACUUM FULL ANALYZE core.nodes');
   if(mode==='held') {await r.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');await r.query('SELECT count(*) FROM core.nodes');}
   await measure(mode,0);
   for(let i=1;i<=1600;i++){
    const t=at(); const rows=await reactivateHistoricPathNodes((sql,p)=>w.query(sql,p),{pathHashes:['AABB','CCDD'],sizeBytes:2,routeType:1,network:'ukmesh',seenAt:t});assert.equal(rows.length,2);
    await w.query('UPDATE core.nodes SET last_seen=$1,last_rx_at=$1,last_mqtt_observer_seen_at=$1 WHERE node_id=$2',[t,observer]);
    if([200,800,1600].includes(i)){await w.query('VACUUM ANALYZE core.nodes');await measure(mode,i);}
   }
   if(mode==='held'){await r.query('COMMIT');await w.query('VACUUM ANALYZE core.nodes');await measure('released',1600);}
  }
 }finally{r.release(true);w.release(true);}
}finally{await pool.end();await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);await admin.end();}
