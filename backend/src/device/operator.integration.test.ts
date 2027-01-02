import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { writeFileSync } from 'node:fs';
import { setTimeout } from 'node:timers/promises';
import test from 'node:test';
import express from 'express';
import { fixture, identity, skip, connectFrame, publishFrame } from '../../test/deviceFixture.js';
import { renderOwnerAcl, OWNER_ACL_RENDERER_VERSION } from '../mqtt/aclManager.js';
import { buildOwnerAclGrants } from '../owner/ownerAclGrants.js';

test('local operator review, immutable logins and reversible single-device migration', {skip}, async t=>{
  const {sql,auth,config,register,claims}=await fixture(t);
  const {createBackendSiteRoutes}=await import('../backend-site/routes.js');
  const {admit,refresh}=await import('./sessions.js');
  const {incident,routeSigned}=await import('./evidence.js');
  const {ownerVerification}=await import('./status.js');
  const app=express();
  app.use(express.json());
  const token=process.env.OPERATOR_SITE_TOKEN=randomUUID();
  app.use(createBackendSiteRoutes({query:sql.query.bind(sql)}));
  const server=app.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(()=>{server.close()});
  const base='http://127.0.0.1:'+(server.address() as {port:number}).port+'/local-api/operator/';
  const url=base+'observer-verification';
  const res=await fetch(base+'login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({token})});
  assert.equal(res.status,200);
  const cookie=res.headers.get('set-cookie')!.split(';')[0]!;
  const {csrfToken}=await (await fetch(base+'session',{headers:{cookie}})).json() as any;
  const load=async(path:string)=>{
    const response=await fetch(url+path,{headers:{cookie}});
    assert.equal(response.status,200);
    assert.match(response.headers.get('cache-control')!,/no-store/);
    return await response.json() as any;
  };
  const act=async(key:string, action:string, extra={}, code=200, id=randomUUID(), csrf=csrfToken) => {
    const revision=(await load('/'+key)).revision;
    const result=await fetch(url+'/'+key+'/action',{method:'POST',headers:{cookie,'x-csrf-token':csrf,
      'idempotency-key':id,'content-type':'application/json'},body:JSON.stringify({revision,action,
        reason:'Checked DEV fixture history',confirmed:true,...extra})});
    const data=await result.json() as any;
    assert.equal(result.status,code,JSON.stringify(data));
    return data;
  };
  const device=await register('newowner');
  const {key}=device;
  await t.test('local authentication, CSRF, reasons, revision, immutable one-time credentials',async()=>{
    assert.equal((await fetch(url)).status,401);
    assert.equal((await fetch(url,{headers:{cookie,'x-forwarded-for':'203.0.113.2'}})).status,403);
    assert.equal((await load('?state=registered&iata=LHR')).items.length,1);
    assert.equal((await load('?flags=open')).items.length,0);
    await act(key,'revoke',{},403,randomUUID(),'invalid');
    await act(key,'revoke',{reason:''},400);
    const {verificationAction}=await import('./operator.js');
    for(const reason of ['password: fixture','Do not store '+key,'Do not store DevFixture_Only_01234567']){
      await assert.rejects(verificationAction(key,{revision:1,action:'revoke',reason,confirmed:true},
        {actor:{id:'operator'},idempotencyKey:randomUUID()},config),/invalid_action/);
    }
    await act(key,'revoke',{confirmed:false},400);
    await act(key,'revoke',{revision:1},409);
    await act(key,'reset-password',{},400);
    await act(key,'approve',{},409);
    assert.equal((await load('/'+key)).history.length,0);
  });
  await t.test('a serious flag blocks approval. Replay does not repeat a change or expose private evidence',async()=>{
    await sql.query(`UPDATE core.device_observers SET first_rx_at=now(),next_check=now()+interval '24 hours',
      state='probation' WHERE node_id=$1`,[key]);
    await auth.withEnrollmentTransaction(client=>incident(client,key,'repeated_stream',true,new Date()));
    assert.equal((await load('?flags=open')).items.length,1);
    const detail=await load('/'+key);
    const owner=await ownerVerification(key,device.username);
    for (const field of ['history','incidents','timeline','witnesses','totals','reason','password']) assert.ok(!(field in owner));
    await act(key,'approve',{},409);
    const request=randomUUID();
    const extra={incident:detail.incidents[0].id,revision:detail.revision};
    assert.equal((await act(key,'resolve',extra,200,request)).replay,false);
    assert.equal((await act(key,'resolve',extra,200,request)).replay,true);
    await act(key,'revoke',extra,409,request);
    await act(key,'extend');
    process.env.UKMESH_DEVICE_PROMOTION='false';
    try {
      assert.equal((await load('/'+key)).canPromote,false);
      await act(key,'approve',{},409);
    } finally { process.env.UKMESH_DEVICE_PROMOTION='true'; }
    await act(key,'reassess',{},409);
    const revision=(await load('/'+key)).revision;
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(device.username,'public'),[]);
    await act(key,'approve');
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(device.username,'public'),[key]);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(device.username,'password'),[]);
    await act(key,'revoke',{revision},409);
    const next=await load('/'+key);
    assert.equal(next.history.length,3);
    assert.equal(Date.parse(next.witness_at)-Date.parse(next.trusted_at),config.maturityMs);
    assert.ok(next.history.every((a:any)=>a.actor.startsWith('browser-session:')));
  });
  await t.test('quarantine and revocation close admission. Explicit restoration starts a fresh evidence epoch',async()=>{
    const lease=await admit(connectFrame(device),config);
    await act(key,'quarantine');
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(device.username,'public'),[]);
    await assert.rejects(refresh(lease),/revoked/);
    await act(key,'revoke');
    await assert.rejects(admit(connectFrame(device),config),/unknown/);
    await act(key,'approve',{},409);
    await act(key,'restore');
    const restored=await load('/'+key);
    assert.equal(restored.state,'registered');
    assert.equal(restored.next_check,null);
    assert.equal(restored.first_rx_at,null);
    await act(key,'approve',{},409);
  });
  await t.test('USB continuity, private testing, explicit ACL barrier, one signed path, rollback',async()=>{
    const radio=identity();
    const other=identity();
    const owner={v:4 as const,sid:randomUUID(),mqttUsername:'oldowner',exp:Date.now()+3600000,gen:0};
    const name=owner.mqttUsername;
    await sql.query('INSERT INTO core.owner_accounts(mqtt_username) VALUES ($1)',[name]);
    for (const k of [radio.key,other.key]) await sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,
      verified_at,verification_method,grant_id) VALUES ($1,$2,now(),'operator-database',$3)`,[name,k,randomUUID()]);
    async function render() {
      const acl=renderOwnerAcl('',buildOwnerAclGrants(await auth.getOwnerAuthorizationSnapshot('password'),new Set(),[]),[]);
      const generation=acl.generation;
      await auth.saveOwnerAclArtifact({...acl,rendererVersion:OWNER_ACL_RENDERER_VERSION,mode:'apply',applied:true});
      await auth.updateOwnerAclState({desiredGeneration:generation,renderedGeneration:generation,appliedGeneration:generation,verified:true});
      writeFileSync(process.env.MOSQUITTO_ACL_PATH!,acl.content);
      assert.ok(!acl.content.includes(key));
      assert.ok(acl.content.includes(other.key));
      return acl.content;
    }
    const before=await render();
    assert.ok(before.includes(radio.key));
    const start=await claims.startClaim({operation:'migrate',publicKey:radio.key,iata:'LHR'},owner,config);
    const binding={...start,owner};
    await claims.proveClaim(binding,radio.prove(start.digest),config);
    await claims.activateClaim(binding,radio.key,config);
    await act(radio.key,'begin-cutover',{},409);
    const lease=await admit(connectFrame(radio),config);
    let published=0;
    const send=async(session:string)=>{
      await setTimeout(4);
      const frame=publishFrame(radio.key);
      return routeSigned({key:radio.key,iata:'LHR',session,sequence:1,receivedAt:Date.now(),
        topic:frame.topic,payload:frame.payload.toString()},config,async()=>{published++});
    };
    assert.equal(await send(lease.id),false);
    assert.equal(published,0);
    assert.equal(await render(),before);
    await act(radio.key,'begin-cutover');
    await assert.rejects(refresh(lease),/revoked/);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(name, 'password'),[other.key]);
    await act(radio.key,'finish-cutover',{},400);
    await act(radio.key,'finish-cutover',{barrierDrained:true},409);
    assert.ok(!(await render()).includes(radio.key));
    await act(radio.key,'finish-cutover',{barrierDrained:true});
    const fresh=await admit(connectFrame(radio,Math.floor(Date.now()/1000)+2),config);
    assert.equal(await send(fresh.id),true);
    assert.equal(published,1);
    await act(radio.key,'rollback');
    await assert.rejects(refresh(fresh),/revoked/);
    await assert.rejects(admit(connectFrame(radio),config),/unknown/);
    assert.equal(await render(),before);
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(name),[radio.key,other.key].sort());
    assert.equal((await load('/'+radio.key)).history.length,3);
    const second=identity();
    await sql.query(`INSERT INTO core.owner_account_nodes(mqtt_username,node_id,verified_at,verification_method,grant_id)
      VALUES ($1,$2,now(),'operator-database',$3)`,[name,second.key,randomUUID()]);
    const claim=await claims.startClaim({operation:'migrate',publicKey:second.key,iata:'LHR'},owner,config);
    await claims.proveClaim({...claim,owner},second.prove(claim.digest),config);
    await claims.activateClaim({...claim,owner},second.key,config);
    await act(second.key,'quarantine');
    const hold=await load('/'+second.key);
    assert.equal(hold.migration,'barrier');
    assert.equal(hold.publishing_method,'none');
    await act(second.key,'restore',{},409);
    assert.ok(!(await render()).includes(second.key));
    await act(second.key,'restore',{barrierDrained:true});
    const clean=await load('/'+second.key);
    assert.equal(clean.state,'registered');
    assert.equal(clean.trusted_at,null);
    assert.equal(clean.migration,'signed');
    await act(second.key,'rollback',{},409);
  });
  await t.test('operator HTTP limits return a redacted, non-cacheable response',async()=>{
    for(let attempt=0;attempt<=30;attempt++){
      const response=await fetch(url+'/'+key+'/action',{method:'POST',headers:{cookie,'x-csrf-token':'incorrect',
        'content-type':'application/json'},body:'{}'});
      if(response.status===429) {
        assert.match(response.headers.get('cache-control')!,/no-store/);
        assert.deepEqual(await response.json(),{error:'rate'});
        return;
      }
      assert.equal(response.status,403);
    }
    assert.fail('Operator actions must be rate limited');
  });
});
