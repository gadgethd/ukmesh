import assert from 'node:assert/strict';
import test from 'node:test';
import mqttPacket, { type IConnectPacket, type IPublishPacket } from 'mqtt-packet';
import { deviceConfig, network } from './config.js';
import { frame, topic, validatePublish, verifyConnect, verifyToken, verifyWill } from './wire.js';
import { identity, connectFrame, statusPayload, publishFrame, login } from '../../test/deviceFixture.js';
import { seal, unseal } from './relay.js';

test('default switches cannot enable registration on other origins', () => {
  assert.equal(deviceConfig({}).registration,false);
  assert.equal(deviceConfig({ UKMESH_DEVICE_REGISTRATION:'true',UKMESH_DEVICE_ENV:'dev',UKMESH_DEVICE_ORIGIN:'https://ukmesh.com' }).registration,false);
});
test('permanent registration requires an explicit signed-only public site', () => {
  const input = { UKMESH_DEVICE_REGISTRATION:'true', UKMESH_DEVICE_MQTT:'true', UKMESH_DEVICE_PROMOTION:'true',
    UKMESH_DEVICE_MIGRATION:'true', UKMESH_DEVICE_TEMPORARY:'false', MQTT_SELF_ENROLLMENT:'false',
    UKMESH_DEVICE_ORIGIN:'https://www.ukmesh.com', UKMESH_DEVICE_ENV:'production' };
  const config = deviceConfig(input);
  assert.ok(config.registration && config.transport && config.promotion);
  assert.ok(!config.migration && !config.temporary && !config.dev);
  assert.equal(config.network,'ukmesh');
  assert.equal(config.topicRoot,'meshcore');
  for (const settings of [{ UKMESH_DEVICE_ENV:'dev' }, { UKMESH_DEVICE_ORIGIN:'https://dev.ukmesh.com' },
    { UKMESH_DEVICE_TEMPORARY:'true' }, { UKMESH_DEVICE_TEMPORARY:'' }, { MQTT_SELF_ENROLLMENT:'true' }]) {
    const disabled = deviceConfig({...input,...settings});
    assert.ok(!disabled.enabled && !disabled.registration && !disabled.transport && !disabled.promotion);
  }
});
test('other site device topics and token audiences are never accepted', async () => {
  const device = identity();
  const now = Math.floor(Date.now()/1000);
  const aud = network === 'ukmesh' ? 'dev.ukmesh.com' : 'www.ukmesh.com';
  const prefix = network === 'ukmesh' ? 'meshcore-test' : 'meshcore';
  await assert.rejects(verifyToken(connectFrame(device,now).username!,login(device,now,{aud}),now), /audience/);
  const packet = publishFrame(device.key);
  packet.topic = [prefix,'LHR',device.key,'packets'].join('/');
  await assert.rejects(validatePublish(packet,device.key,'LHR',Date.now()), /topic/);
});
test('firmware header, full key, signature, audience, one hour lifetime and clock skew', async () => {
  const device = identity();
  const now = Math.floor(Date.now()/1000);
  const connect = connectFrame(device,now);
  const username = connect.username!;
  const token = login(device,now);
  assert.equal((await verifyToken(username,token,now)).key,device.key);
  assert.equal((await verifyToken(username,token,now-60)).key,device.key);
  assert.equal((await verifyToken(username,token,now+3660)).key,device.key);
  for (const [user, pass, at] of [[username,token,now-61],[username,token,now+3661],[username,token,0],
    [username.toLowerCase(),token,now],[username,token+'.more',now],[username,token.slice(1),now],
    [username,token.slice(0,-128)+'0'.repeat(128),now],[username,login(device,now,{aud:'another.example'}),now],
    [username,login(device,now,{exp:now+3601}),now],[username,login(device,now,{exp:now-1}),now],
    [username,login(device,now,{publicKey:identity().key}),now]] as const) {
    await assert.rejects(verifyToken(user,pass,at));
  }
  const bytes = mqttPacket.generate(connect);
  const decoded = frame(bytes) as IConnectPacket;
  assert.equal((await verifyConnect(decoded,Date.now())).key,device.key);
  verifyWill(decoded,device.key,'LHR',Date.now());
  assert.throws(()=>verifyWill(decoded,device.key,'NCL',Date.now()));
  assert.throws(()=>verifyWill(decoded,identity().key,'LHR',Date.now()));
  assert.throws(()=>verifyWill(decoded,device.key,'LHR',Date.now()+62000));
  for (const changes of [{retain:false},{qos:1 as const},{payload:statusPayload(device.key)}]) {
    assert.throws(()=>verifyWill({...decoded,will:{ ...decoded.will!,...changes }},device.key,'LHR',Date.now()));
  }
  for (const bad of [Buffer.alloc(4097),Buffer.concat([bytes,bytes]),bytes.subarray(0,-1),Buffer.from([0x82,0])]) assert.throws(()=>frame(bad));
});
test('wire identity ignores routes, forged hash, metadata and client-side trust claims',async () => {
  const key = identity().key;
  const validate = (p: IPublishPacket) => validatePublish(p,key,'LHR',Date.now());
  const item = await validate(publishFrame(key,{hash:'FF',source:'trusted',authenticated:true}));
  assert.equal(item.rx,true);
  assert.equal(item.packetId,(await validate(publishFrame(key,{raw:'0D01AADEADBEEF'}))).packetId);
  assert.doesNotMatch(item.payload.toString(),/trusted|authenticated|hash/);
  assert.equal((await validate(publishFrame(key,{direction:'tx'}))).rx,false);
  for (const p of [publishFrame(key,{origin_id:identity().key}),publishFrame(key,{raw:'00'}),publishFrame(key,{raw:'00AACC'}),
    publishFrame(key,{direction:'RX'}),publishFrame(key,{timestamp:'2026-01-01T00:00:00Z'}),publishFrame(key,{raw:'GG'}),
    {...publishFrame(key),retain:true},{...publishFrame(key),dup:true},{...publishFrame(key),topic:'$SYS/foo'},
    {...publishFrame(key),topic:topic('NCL',key,'packets')},{...publishFrame(key),payload:Buffer.alloc(2049)}]) {
    await assert.rejects(validate(p));
  }
  const sealed = seal('fixture', {id:'lease',key,iata:'LHR',owner:'fixture'}, item, 1,Date.now());
  assert.equal(unseal('fixture',sealed).key,key);
  sealed[90] ^= 1;
  assert.throws(()=>unseal('fixture',sealed));
});
