// Invoked only inside the network namespace of test-restore-owner-layouts.sh.
// Exercise the compiled cleanup with the role and search path used on restores.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
assert.match(process.env.OWNER_DATABASE_URL ?? '',/^postgresql:\/\/meshcore_owner@localhost\/restored_(?:separate|consolidated)$/);
const {withEnrollmentTransaction:transaction,closeOwnerAuthDb}=await import('./dist/owner/ownerAuth.js');
const {expireTemporaryObservers}=await import('./dist/device/expiry.js');
const id=randomUUID();
const account='restore-one-hour';
const key='E'.repeat(64);
try {
  await transaction(async client=>{
    assert.equal((await client.query('SELECT current_user AS role')).rows[0].role,'meshcore_owner');
    await client.query(`INSERT INTO core.owner_accounts(mqtt_username,login_method,temporary_id)
      VALUES ($1,'argon2id',$2)`,[account,id]);
    await client.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method,publishing_method)
      VALUES ($1,$2,now(),'usb-proof','device')`,[account,key]);
    await client.query(`INSERT INTO core.owner_grant_audit(event_id,mqtt_username,node_id,event_type,source,actor,reason)
      VALUES ($1,$2,$3,'grant','usb-proof','device-enrollment','Disposable trial')`,[id,account,key]);
    await client.query(`INSERT INTO core.device_observers(node_id,mqtt_username,iata,registered_at,expires_at,session_id)
      VALUES ($1,$2,'LHR',now()-interval '1 hour',now(),$3)`,[key,account,id]);
    await client.query("INSERT INTO owner_sessions(session_id,mqtt_username,expires_at) VALUES($1,$2,now()+interval '10 minutes')",[id,account]);
    await client.query("INSERT INTO core.device_receipts VALUES ('test',decode(repeat('cd',32),'hex'),$1,now())",[key]);
    await client.query("UPDATE core.device_watermark SET stored=stored+1 WHERE source='signed'");
  });
  assert.deepEqual(await expireTemporaryObservers(),[{node_id:key,mqtt_username:account}]);
  assert.deepEqual(await expireTemporaryObservers(),[]);
  await transaction(async client=>{
    for (const table of ['owner_sessions','core.owner_accounts','core.owner_grant_audit','core.owner_account_nodes','core.device_observers']) {
      assert.equal((await client.query('SELECT 1 FROM '+table+' WHERE mqtt_username=$1',[account])).rowCount,0,table);
    }
    assert.equal((await client.query("SELECT 1 FROM core.device_watermark WHERE source='signed' AND stored=1")).rowCount,1);
    assert.equal((await client.query(`SELECT 1 FROM core.device_receipts r JOIN core.device_observers d USING(node_id)
      WHERE d.mqtt_username='restore-signed' AND d.expires_at IS NULL`)).rowCount,1);
  });
} finally { await closeOwnerAuthDb(); }
