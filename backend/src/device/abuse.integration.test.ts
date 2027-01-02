import assert from 'node:assert/strict';
import test from 'node:test';
import { fixture, identity, skip } from '../../test/deviceFixture.js';
import { ActivityMonitor } from './abuse.js';

test('privacy, abuse detection, legacy attribution and storage limits', {skip},async t=>{
  const {sql,register,config}=await fixture(t);
  const {assess,maintainEvidence}=await import('./assessment.js');
  const {legacyIndex}=await import('./evidence.js');
  const first=new Date(Date.UTC(2026,8,1));
  const end=new Date(+first+86440000);
  const one=await register('radioone');
  const two=await register('radiotwo');
  const quiet=await register('isolated');
  const reporter=identity();
  const ids=Array.from({length:120},(_,i)=>Buffer.alloc(32,i+1));
  const times=ids.map((_,i)=>new Date(+first+i*600000));
  await t.test('copied streams cannot witness each other or pass even with traffic from other days',async()=>{
    await sql.query(`UPDATE core.device_observers SET state='probation',first_rx_at=$1,next_check=$1::timestamptz+interval '24 hours'`,[first]);
    for (const device of [one,two]) await sql.query(`INSERT INTO core.device_receipts(network,node_id,packet_id,received_at)
      SELECT 'test',$1,* FROM unnest($2::bytea[],$3::timestamptz[])`,[device.key,ids,times]);
    await sql.query(`INSERT INTO core.device_witnesses(network,node_id,mqtt_username,packet_id,received_at)
      SELECT 'test',$1,'unattributed',* FROM unnest($2::bytea[],$3::timestamptz[])`,[reporter.key,ids,times.map(d=>new Date(+d-2*86400000))]);
    await sql.query(`INSERT INTO core.device_watermark(source,complete_through) VALUES ('legacy',$1),('signed',$1)`,[end]);
    assert.equal(await assess(config,end),3);
    const flags=(await sql.query('SELECT category,serious FROM core.device_incidents ORDER BY category')).rows;
    assert.deepEqual(flags.map(f=>f.category),['correlated_stream','correlated_stream','historical_stream','historical_stream']);
    assert.ok(flags.every(f=>f.serious));
    assert.equal((await sql.query("SELECT FROM core.device_observers WHERE state<>'probation'")).rowCount,0);
    assert.equal((await sql.query('SELECT FROM core.device_incidents WHERE node_id=$1',[quiet.key])).rowCount,0);
    assert.equal((await sql.query("SELECT FROM core.device_windows WHERE (totals->>'matched')::int>0")).rowCount,0);
  });
  await t.test('legacy indexing requires a single attributable grant and accounts for lost rows under pressure',async()=>{
    const index=legacyIndex({...config,maxRows:1});
    const item={key:reporter.key,at:+end,packetId:ids[0]!.toString('hex')};
    index.observe(item);
    await index.flush(+end);
    const stored=async()=>(await sql.query("SELECT stored,lost_through FROM core.device_watermark WHERE source='legacy'")).rows[0];
    assert.equal(+(await stored()).stored,0);
    for (const name of ['witness-a','witness-b']) {
      await sql.query('INSERT INTO core.owner_accounts(mqtt_username) VALUES ($1)',[name]);
      await sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method)
        VALUES ($1,$2,$3,'operator-database')`,[name,reporter.key,first]);
    }
    index.observe(item);
    await index.flush(+end);
    assert.equal(+(await stored()).stored,0);
    await sql.query("UPDATE core.owner_account_nodes SET revoked_at=now() WHERE mqtt_username='witness-a'");
    index.observe(item);
    await index.flush(+end);
    assert.equal(+(await stored()).stored,1);
    index.observe({...item,at:+end+1});
    await index.flush(+end+1);
    assert.equal(+(await stored()).stored,1);
    assert.equal(+(await stored()).lost_through,+end+1);
    await maintainEvidence(new Date(+first+100*86400000));
    assert.equal((await sql.query('SELECT FROM core.device_windows')).rowCount,0);
    assert.equal((await sql.query('SELECT FROM core.device_receipts')).rowCount,240);
  });
  await t.test('anomalies are flagged while silence does not create an incident',()=>{
    const monitor=new ActivityMonitor();
    const flags=[];
    const event={payload:Buffer.alloc(0),topic:'fixture',rx:true,hops:33,historical:true,packetId:'one'};
    for (let i=0;i<120;i++) flags.push(...monitor.observe('fixture',{...event,cell:i?[56,1]:[51,0]},+first+i));
    assert.deepEqual(flags.map(f=>f[0]).sort(),['location_change','old_adverts','rate_change','repeated_stream','route_anomaly']);
    assert.deepEqual(monitor.observe('fixture',event,+end),[]);
  });
});
