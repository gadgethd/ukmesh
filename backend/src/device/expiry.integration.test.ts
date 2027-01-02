import assert from 'node:assert/strict';
import test from 'node:test';
import { connectFrame, fixture, identity, publishFrame, skip } from '../../test/deviceFixture.js';
import { deviceConfig, origin } from './config.js';

test('temporary mode is DEV only and cannot promote or migrate', () => {
  const input = { UKMESH_DEVICE_TEMPORARY:'true', UKMESH_DEVICE_ENV:'dev', UKMESH_DEVICE_PROMOTION:'true',
    UKMESH_DEVICE_MIGRATION:'true', UKMESH_DEVICE_ORIGIN:origin };
  const config = deviceConfig(input);
  assert.ok(config.temporary && !config.promotion && !config.migration);
  assert.equal(deviceConfig({...input,UKMESH_DEVICE_ORIGIN:'https://ukmesh.com'}).temporary,false);
  assert.equal(deviceConfig({...input,UKMESH_DEVICE_ENV:'live'}).temporary,false);
  assert.equal(deviceConfig({}).temporary,false);
});

test('one-hour DEV registrations expire without a visitor or a connected broker', {skip}, async t => {
  process.env['UKMESH_DEVICE_TEMPORARY']='true';
  const {sql,auth,claims,config,register}=await fixture(t);
  const {expireTemporaryObservers,startExpiry}=await import('./expiry.js');
  const {ownerVerification,ownerDeviceAccess}=await import('./status.js');
  const {admit,refresh}=await import('./sessions.js');
  const {routeSigned}=await import('./evidence.js');
  const device=await register('trial');
  const uid=await auth.ownerTrialId('trial');
  assert.ok(uid);
  const session=await auth.createOwnerSession('trial',7200000,uid);
  const before=await ownerVerification(device.key,'trial');
  assert.equal(before.expiresAt.getTime()-before.registeredAt.getTime(),3600_000);
  assert.deepEqual(await auth.getOwnerNodeIdsForUsername('trial','public'),[]);
  const lease=await admit(connectFrame(device),config);
  assert.equal(lease.expiresAt,before.expiresAt.getTime());
  const frame=publishFrame(device.key);
  const event={topic:frame.topic,payload:String(frame.payload),receivedAt:Date.now(),session:lease.id,
    key:device.key,iata:lease.iata,sequence:1};
  const noPublic=async()=>{assert.fail('temporary observer reached public ingestion');};
  await routeSigned(event,config,noPublic);
  const after=await ownerVerification(device.key,'trial');
  assert.equal(after.distinctReceptions,1);
  assert.equal(after.nextCheck,null);
  assert.deepEqual(after.expiresAt,before.expiresAt);
  assert.deepEqual(await expireTemporaryObservers(),[]);
  const owner={v:4 as const,mqttUsername:'trial',sid:session.sessionId,exp:session.expiresAt,gen:0};
  const linked=identity();
  const second=await claims.startClaim({operation:'link',publicKey:linked.key,iata:''},owner,config);
  await assert.rejects(claims.proveClaim({...second,owner},linked.prove(second.digest),config,'a'.repeat(32)), /invalid_request/);
  await claims.proveClaim({...second,owner},linked.prove(second.digest),config,'Field test');
  assert.deepEqual((await ownerDeviceAccess('trial')).setupNames,{[linked.key]:'Field test'});
  assert.equal((await ownerDeviceAccess('trial')).signedKeys.length,2);
  // Advance only our isolated database row to the boundary, leaving cleanup paused.
  const expire=(key:string)=>sql.query(`UPDATE core.device_observers SET
    registered_at=now()-interval '1 hour',expires_at=now() WHERE node_id=$1`,[key]);
  await expire(device.key);
  await assert.rejects(refresh(lease),/revoked/);
  await assert.rejects(admit(connectFrame(device),config),/unknown/);
  await assert.rejects(routeSigned({...event,sequence:2},config,noPublic),/stale_session/);
  await assert.rejects(ownerVerification(device.key,'trial'),/not_found/);
  assert.deepEqual((await ownerDeviceAccess('trial')).signedKeys,[linked.key]);
  assert.deepEqual(await auth.getOwnerNodeIdsForUsername('trial'),[linked.key]);
  const sweeps=await Promise.all([expireTemporaryObservers(),expireTemporaryObservers()]);
  assert.equal(sweeps.flat().length,1);
  assert.equal(await auth.isOwnerSessionActive(session.sessionId,'trial'),true);
  assert.equal(await auth.ownerTrialId('trial'),uid);
  await expire(linked.key);
  const done=new Promise<string>(resolve=>{
    const timer=setTimeout(()=>resolve('timeout'),4000);
    const close=startExpiry(user=>{clearTimeout(timer);resolve(user);},true);
    t.after(close);
  });
  assert.equal(await done,'trial');
  assert.equal(await auth.isOwnerSessionActive(session.sessionId,'trial'),false);
  assert.equal(await auth.ownerTrialId('trial'),null);
  for (const table of ['core.device_observers','core.device_claims','core.device_receipts','core.device_incidents',
    'core.device_windows','core.device_audit','core.owner_accounts','core.owner_account_nodes','core.owner_grant_audit','owner_sessions']) {
    assert.equal((await sql.query(`SELECT 1 FROM ${table} LIMIT 1`)).rowCount,0,table);
  }
  const next=await register('trial');
  assert.notEqual(await auth.ownerTrialId('trial'),uid);
  await assert.rejects(auth.createOwnerSession('trial',60000,uid),/OWNER_SESSION_STORE_UNAVAILABLE/);
  assert.equal(await auth.isOwnerSessionActive(session.sessionId,'trial'),false);
  assert.equal((await ownerVerification(next.key,'trial')).state,'registered');
  // An old password must not work after the same handle has been registered again.
  const {verifyOwnerLogin}=await import('./password.js');
  assert.equal(await verifyOwnerLogin('trial',device.password,async()=>true),false);
  assert.equal(await verifyOwnerLogin('trial',next.password,async()=>false),true);

  await t.test('new proof-only grants on existing accounts expire separately',async()=>{
    const key=identity().key;
    await sql.query("INSERT INTO core.owner_accounts(mqtt_username) VALUES ('established')");
    await sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method)
      VALUES ('established',$1,now(),'operator-database')`,[key]);
    const existing=await auth.createOwnerSession('established',3600000,null);
    const established={...owner,mqttUsername:'established',sid:existing.sessionId};
    const add=identity();
    const start=await claims.startClaim({operation:'link',publicKey:add.key,iata:''},established,config);
    await claims.proveClaim({...start,owner:established},add.prove(start.digest),config);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('established','public'),[key]);
    await expire(add.key);
    assert.equal((await expireTemporaryObservers()).length,1);
    assert.equal(await auth.isOwnerSessionActive(existing.sessionId,'established'),true);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('established'),[key]);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername('established','password'),[key]);
    assert.equal((await ownerVerification(next.key,'trial')).state,'registered');
  });
});
