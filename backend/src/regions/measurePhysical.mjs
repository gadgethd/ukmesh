import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {pathToFileURL} from 'node:url';
import path from 'node:path';
import {performance} from 'node:perf_hooks';
import pg from 'pg';
import { readScopedPackets } from './scopedPackets.ts';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.ts';
import { assertLocalDatabaseUrl } from '../tools/sampleData.ts';
const endpoint=process.env.TEST_SAMPLE_DATABASE_URL;assertLocalDatabaseUrl(endpoint);assert.equal(process.env.GITHUB_ACTIONS,'true');
const token='mvcc_'+process.pid+'_'+Date.now(),expected='lean_10x_'+token;
const admin=new pg.Client({connectionString:endpoint});await admin.connect();await admin.query(`CREATE DATABASE ${expected}`);
const url=new URL(endpoint);url.pathname='/'+expected;
const pool=new pg.Pool({connectionString:url.href,options:POST_MOVE_SEARCH_PATH,max:2});
try {
 await bootstrapBaseSchemaFixture(pool);
 const seed=await pool.connect();
 try {await seed.query('BEGIN');await seed.query('SET LOCAL session_replication_role=replica');
  await seed.query(`INSERT INTO mesh.packets(time,packet_hash,topic,network,route_type,raw_hex,rx_node_id,path_hashes,path_hash_size_bytes,is_private,visibility_ok)
   SELECT now()-interval '7 days'+i*interval '1 second',upper(md5((i%98304)::text))||upper(md5((-i%98304)::text)),'fixture','ukmesh',CASE WHEN i%3=0 THEN 1 ELSE 0 END,md5(i::text),left(md5((i%2000)::text),12),array['AABB',(i%17)::text],2,false,true FROM generate_series(1,160000) i`);
  await seed.query('UPDATE ops.packet_visibility_materialization_state SET visibility_generation=(SELECT generation FROM ops.public_visibility_state WHERE singleton) WHERE singleton');await seed.query('COMMIT');await seed.query('ANALYZE mesh.packets');
 }finally{seed.release(true);}
let sql;
await readScopedPackets({async query(config){const q=config.text||config;
  if(q.includes('indexed_observations')) return {rows:[{first:'a',last:'b',observations:1}]};
  if(q.startsWith('DECLARE')) sql=q; return {rows:[]};}}, {windowDays:92,maxPackets:550000,statementTimeoutMs:120000},()=>{},()=>{});
assert.ok(sql?.startsWith('DECLARE scoped_region_packets NO SCROLL CURSOR FOR WITH'));
const client=new pg.Client({connectionString:url.href,application_name:'owned-region-middle-diagnostic',statement_timeout:20000,query_timeout:21000});
await client.connect();
try {
 await client.query("SET temp_file_limit='384MB'");
 await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
 const cap=(await client.query("SELECT setting::int AS kb FROM pg_settings WHERE name='temp_file_limit'")).rows[0].kb;
 assert.ok(cap>0 && cap<=393216,'bounded diagnostic temp space required');
 const full=process.env.REGION_SCOPE_PROBE==='92d',width=full?262144:32768;
 let range;
 if(full)range=(await client.query("SELECT (transaction_timestamp()-interval '92 days')::text lo,transaction_timestamp()::text hi")).rows[0];
 else range=(await client.query("SELECT min(t)::text lo,max(t)::text hi FROM (SELECT p.time t FROM mesh.packets p WHERE p.time>transaction_timestamp()-interval '92 days' AND p.time<=transaction_timestamp()-interval '1 day' ORDER BY time DESC LIMIT 131072) sample")).rows[0];
 const spans=[];let lower=range.lo,raw=0;
 while(true){
  const b=(await client.query(`SELECT max(t)::text last,count(*)::int n FROM (SELECT time t FROM mesh.packets WHERE time ${spans.length===0&&full?'>':'>='} $1::timestamptz AND time<=$2::timestamptz ORDER BY time LIMIT $3) span`,[lower,range.hi,width])).rows[0];
  if(!b.n)break;
  assert.ok(spans.length<16 && (b.n<width || b.last!==lower),'time sort run admission');
  if(b.n===width){const total=(await client.query(`SELECT count(*)::int n FROM mesh.packets WHERE time ${spans.length===0&&full?'>':'>='} $1 AND time<$2`,[lower,b.last])).rows[0].n;assert.ok(total<=width);raw+=total;}else raw+=b.n;
  spans.push({lo:lower,hi:b.n<width?range.hi:b.last,final:b.n<width});if(b.n<width)break;lower=b.last;
 }
 assert.ok(spans.length>0);
 const select=sql.slice(sql.indexOf('SELECT p.packet_hash'),sql.indexOf('), packet_observation_groups'));
 const args=[];const arms=spans.map((band,i)=>{
  const n=args.length;args.push(band.lo,band.hi);
  const capture=select.replace('p.time > transaction_timestamp() - make_interval(days => $1)',`p.time ${full&&i===0?'>':'>='} $${n+1}::timestamptz`).replace('p.time <= transaction_timestamp()',`p.time ${band.final?'<=':'<'} $${n+2}::timestamptz`).replace('AND p.packet_hash BETWEEN $2 AND $3','');
  return `(WITH time_band AS MATERIALIZED (${capture}) SELECT * FROM time_band ORDER BY packet_hash)`;
 });
 const query='DECLARE scoped_region_packets NO SCROLL CURSOR WITH HOLD FOR WITH scoped_observations AS (SELECT * FROM ('+arms.join(' UNION ALL ')+') time_runs ORDER BY packet_hash\n'+sql.slice(sql.indexOf('), packet_observation_groups'));
 await client.query(`SET LOCAL work_mem='${Math.max(128,Math.floor(16384/spans.length))}kB'`);
 await client.query("SET LOCAL random_page_cost=4");await client.query("SET LOCAL effective_cache_size='512MB'");await client.query('SET LOCAL enable_bitmapscan=on');
 await client.query("SET LOCAL statement_timeout='90s'");
 const plan=(await client.query('EXPLAIN (FORMAT JSON) '+query,args)).rows[0]['QUERY PLAN'][0].Plan;
 const nodes={};let hasMerge=false,globalSort=false;
 function visit(p,sortAbove=false){const k=p['Node Type'];nodes[k]=(nodes[k]||0)+1;if(k==='Merge Append'){hasMerge=true;if(sortAbove)globalSort=true;}if(k==='Append'&&sortAbove&&p.Plans?.some(q=>q['Node Type']==='Subquery Scan'))globalSort=true;for(const c of p.Plans||[])visit(c,sortAbove||k==='Sort');}visit(plan);
 console.log('REGION_PHYSICAL '+JSON.stringify({raw,bands:spans.length,nodes,hasMerge,globalSort}));
 if(globalSort||(!hasMerge&&spans.length>1)){await client.query('ROLLBACK');}else{
  let reference;let expectedGroups=0;
  if(!full){
   const classic=sql.replace('p.time > transaction_timestamp() - make_interval(days => $1)','p.time >= $1::timestamptz').replace('p.time <= transaction_timestamp()','p.time <= $2::timestamptz').replace('p.packet_hash BETWEEN $2 AND $3','p.packet_hash BETWEEN $3 AND $4');
   const ref=createHash('sha256');let prior;
   while(true){const params=[range.lo,range.hi];if(prior!==undefined)params.push(prior);
    const b=(await client.query(`SELECT min(packet_hash) lo,max(packet_hash) hi,count(*)::int n FROM (SELECT packet_hash FROM mesh.packets WHERE time>=$1 AND time<=$2 ${prior!==undefined?'AND packet_hash>$3':''} ORDER BY packet_hash LIMIT 32768) bounded`,params)).rows[0];if(!b.n)break;
    await client.query(classic,[range.lo,range.hi,b.lo,b.hi]);while(true){const {rows}=await client.query('FETCH FORWARD 2048 FROM scoped_region_packets');expectedGroups+=rows.length;for(const row of rows)ref.update(JSON.stringify(row)+'\n');if(rows.length<2048)break;}await client.query('CLOSE scoped_region_packets');prior=b.hi;
   }reference=ref.digest('hex');
  }
  const initial=performance.now();await client.query(query,args);
  await client.query({text:'COMMIT',query_timeout:95000});const sourceMs=Math.round(performance.now()-initial);
  const check=new pg.Client({connectionString:url.href});await check.connect();try{const b=(await check.query('SELECT backend_xmin IS NULL AS released FROM pg_stat_activity WHERE pid=$1',[client.processID])).rows[0];assert.equal(b.released,true);}finally{await check.end();}
  const digest=createHash('sha256');let groups=0;while(true){const {rows}=await client.query('FETCH FORWARD 2048 FROM scoped_region_packets');for(const row of rows)digest.update(JSON.stringify(row)+'\n');groups+=rows.length;if(rows.length<2048)break;}await client.query('CLOSE scoped_region_packets');const finalHash=digest.digest('hex');if(reference){assert.equal(finalHash,reference);assert.equal(groups,expectedGroups);}console.log('REGION_PHYSICAL '+JSON.stringify({groups,sourceMs,elapsed:Math.round(performance.now()-initial),releasedXmin:true,orderedParity:reference?true:null}));
 }
}finally{await client.end();}
}finally{await pool.end();await admin.query(`DROP DATABASE ${expected} WITH (FORCE)`);await admin.end();}
