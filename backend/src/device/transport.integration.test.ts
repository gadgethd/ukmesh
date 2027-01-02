import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import mqttPacket from 'mqtt-packet';
import { WebSocket } from 'ws';
import { fixture, skip, connectFrame, statusPayload, publishFrame } from '../../test/deviceFixture.js';
import { topic, type Accepted } from './wire.js';
import { relayClient, relayTopic } from './relay.js';

async function until(check: () => boolean | Promise<boolean>, message: string) {
  for (let i=0; i<100; i++) { if (await check()) return; await delay(30); }
  assert.fail(message);
}
test('real Mosquitto relay, signed WebSocket and transactional receipt gate', {
  skip: skip || (!process.env['UKMESH_DEVICE_RELAY'] && 'Requires isolated DEV relay'),timeout:30_000,
}, async t => {
  const { sql, auth, config, register, addCleanup } = await fixture(t);
  const { serveGateway } = await import('./main.js');
  const { startConnector } = await import('./connector.js');
  const { claimStatus } = await import('./status.js');
  const { routeSigned } = await import('./evidence.js');
  const { Budget } = await import('./sessions.js');
  const publicSink: Accepted[] = [];
  const publish = async (item: Accepted) => { publicSink.push(item); };
  const connector = startConnector(config,publish,()=>true);
  const gateway = await serveGateway('127.0.0.1',0);
  addCleanup(async () => { await gateway.close(); await connector.close(); });
  await until(()=>gateway.ready && connector.ready,'Relay was not ready');
  const device = await register('home');
  const other = await register();
  const first = Math.floor(Date.now()/1000);
  const url = 'ws://127.0.0.1:'+gateway.port+'/mqtt-device';
  async function open(packet: ReturnType<typeof connectFrame>, accept = true) {
    const ws = new WebSocket(url,'mqtt');
    await once(ws,'open');
    const response = once(ws,accept?'message':'close');
    ws.send(mqttPacket.generate(packet));
    const [result] = await response;
    if (accept) assert.deepEqual(result,Buffer.from([0x20,2,0,0]));
    return ws;
  }
  const status = async (binding = device.binding) => {
    const value = await claimStatus(binding);
    assert.ok(value.configured && 'connected' in value, 'Expected an activated registration');
    return value;
  };
  const verify = async (sqlText:string) => (await sql.query(sqlText,[device.key])).rows[0];
  const connect = connectFrame(device, first);
  const ws = await open(connect);
  await t.test('login is separate from online status, TX and RX', async () => {
    const login = await status();
    assert.ok(login.authenticated && login.connected);
    assert.ok(!login.status && !login.received);
    const online = { cmd:'publish' as const, qos:0 as const,retain:true,dup:false,
      topic:topic('LHR',device.key,'status'),payload:statusPayload(device.key) };
    ws.send(mqttPacket.generate(online));
    await until(async () => !!(await status()).status,'fresh online not received');
    ws.send(mqttPacket.generate(publishFrame(device.key,{direction:'tx'})));
    await until(async () => +(await verify('SELECT last_sequence FROM core.device_observers WHERE node_id=$1')).last_sequence === 2,'no TX');
    assert.equal((await status()).received,false);
    ws.send(mqttPacket.generate(publishFrame(device.key)));
    await until(async () => !!(await status()).received,'no RX');
    assert.equal((await status()).state,'probation');
    assert.equal(publicSink.length,0);
    assert.equal((await sql.query('SELECT * FROM core.device_receipts')).rowCount,1);
    assert.equal((await sql.query('SELECT * FROM core.device_witnesses')).rowCount,0);
  });
  await t.test('replay and duplicate login fail before takeover, short-ID collisions stay separate', async () => {
    await open(connect,false);
    await open(connectFrame(device,first+1),false);
    const collision = await open({...connectFrame(other),clientId:connect.clientId});
    assert.equal(ws.readyState,WebSocket.OPEN);
    assert.equal(collision.readyState,WebSocket.OPEN);
    const denied = once(collision,'close');
    collision.send(mqttPacket.generate(publishFrame(device.key)));
    await denied;
    assert.equal(ws.readyState,WebSocket.OPEN);
    assert.equal(publicSink.length,0);
    const budget = new Budget(1);
    budget.take('same',1,0);
    assert.throws(()=>budget.take('same',1,1000));
    budget.take('second',1,60_001);
  });
  await t.test('connector cannot write to itself and unsigned payloads cannot be substituted', async () => {
    // More than one connector with the service ID would evict the real one.
    const reader = relayClient('connector','fixture-reader');
    try {
      await until(() => reader.connected, 'Read-only relay client did not connect');
      await reader.publishAsync(relayTopic,Buffer.from('no authority'),{qos:1});
      await delay(80);
      assert.equal(publicSink.length,0);
    } finally { await reader.endAsync(true); }
  });
  await t.test('only new receipts pass the public boundary, revocation terminates the session', async () => {
    const record = await verify('SELECT session_id,first_rx_at FROM core.device_observers WHERE node_id=$1');
    await delay(10);
    await sql.query("UPDATE core.device_observers SET state='trusted',trusted_at=now(),witness_at=now()+interval '7 days' WHERE node_id=$1",[device.key]);
    const p = publishFrame(device.key);
    const delayed = { key:device.key,iata:'LHR',session:record.session_id,sequence:4,
      topic:p.topic,payload:String(p.payload),receivedAt:record.first_rx_at.getTime() };
    assert.equal(await routeSigned(delayed,config,publish),false);
    await assert.rejects(routeSigned(delayed,config,publish),/stale_session/);
    assert.equal(publicSink.length,0);
    // Emulate an originally delayed frame by using the next two sequence numbers.
    await delay(5);
    ws.send(mqttPacket.generate(publishFrame(device.key,{ raw:'0D0000000001' })));
    ws.send(mqttPacket.generate(publishFrame(device.key,{ raw:'0D0000000002' })));
    await until(()=>publicSink.length===1,'trusted packet never reached normal intake');
    assert.equal((await sql.query('SELECT * FROM core.device_witnesses')).rowCount,0);
    const closing = once(ws,'close');
    await auth.revokeOwnerGrant(device.username,device.key,{ actor:'owner',reason:'owner-removed' });
    await closing;
    await open(connectFrame(device,first+2),false);
    assert.equal((await verify('SELECT state FROM core.device_observers WHERE node_id=$1')).state,'revoked');
  });
  await t.test('reconnect requires a newly issued token and old offline events cannot disconnect it',async () => {
    await until(async () => !(await status(other.binding)).connected,'old lease was not cleared');
    const old = await open(connectFrame(other,first+3));
    const prior = (await sql.query('SELECT session_id FROM core.device_observers WHERE node_id=$1',[other.key])).rows[0];
    const close = once(old,'close');
    old.send(Buffer.from([0x82,0]));
    await close;
    await until(async () => !(await status(other.binding)).connected,'disconnect was not recorded');
    await open(connectFrame(other,first+3),false);
    const fresh = await open(connectFrame(other,first+4));
    const { disconnect } = await import('./sessions.js');
    await disconnect({ id:prior.session_id,key:other.key,owner:other.username,iata:'LHR' });
    assert.equal((await status(other.binding)).connected,true);
    fresh.close();
  });
});
