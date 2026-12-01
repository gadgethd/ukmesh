import assert from 'node:assert/strict';
import test from 'node:test';
import net from 'node:net';
import { once } from 'node:events';
import mqtt, { type MqttClient } from 'mqtt';
import mqttPacket from 'mqtt-packet';
import { installDurableMqttIntake } from './durableIntake.js';
import { ramMqttDeliveryKey } from '../db/observationIdentity.js';

test('queued QoS 1 writes wait for ordered redelivery after their stream fails', async () => {
  const writes: number[] = [], acks: number[] = [];
  const failures: Error[] = [];
  const client = { connected: true, stream: {}, _sendPacket: (packet: { messageId: number }) => acks.push(packet.messageId) } as unknown as MqttClient;
  const failFirst = Promise.withResolvers<void>();
  const intake = installDurableMqttIntake(client, async packet => {
    writes.push(packet.messageId!);
    if (writes.length === 1) await failFirst.promise;
  }, error => failures.push(error), { concurrency: 1 });
  const send = (id: number) => {
    client.handleMessage({ cmd: 'publish', qos: 1, topic: 'owned/packets', payload: Buffer.alloc(0), messageId: id } as never,
      () => (client as any)._sendPacket({ cmd: 'puback', messageId: id }));
  };
  for (const id of [1, 2, 3]) send(id);
  failFirst.reject(new Error('write failed'));
  await intake.drain();
  assert.equal(failures.length, 1);
  assert.deepEqual(writes, [1]);
  assert.deepEqual(acks, []);
  Object.assign(client, { stream: {} });
  for (const id of [1, 2, 3]) send(id);
  await intake.drain();
  assert.deepEqual(writes, [1, 1, 2, 3]);
  assert.deepEqual(acks, [1, 2, 3]);
});

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(check: () => boolean) {
  const deadline = Date.now() + 5_000;
  while (!check() && Date.now() < deadline) await pause(10);
  assert.ok(check(), 'condition did not settle');
}

test('wire: backlog processes keepalive responses while PUBACK waits for commit', async (t) => {
  let pings = 0;
  let acks = 0;
  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    const parser = mqttPacket.parser();
    socket.on('data', (data) => parser.parse(data));
    parser.on('packet', (packet) => {
      if (packet.cmd === 'connect') {
        socket.write(mqttPacket.generate({ cmd: 'connack', returnCode: 0, sessionPresent: false }));
        for (let messageId = 1; messageId <= 30; messageId++) {
          socket.write(mqttPacket.generate({ cmd: 'publish', topic: 'test/packets', payload: 'data', qos: 1, messageId, dup: false, retain: false }));
        }
      }
      if (packet.cmd === 'pingreq') { pings++; socket.write(mqttPacket.generate({ cmd: 'pingresp' })); }
      if (packet.cmd === 'puback') acks++;
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  let release!: () => void;
  const commit = new Promise<void>((resolve) => { release = resolve; });
  const errors: string[] = [];
  const queueWaits: number[] = [];
  const wireAcks: number[] = [];
  const client = mqtt.connect(`mqtt://127.0.0.1:${(server.address() as net.AddressInfo).port}`, { clientId: 'durable-intake-test', keepalive: 1, reconnectPeriod: 0, clean: false });
  client.on('error', (error) => errors.push(error.message));
  installDurableMqttIntake(client, () => commit, (error) => errors.push(error.message), {
    observeQueueWait: (seconds) => queueWaits.push(seconds),
    observeWireAck: (seconds) => wireAcks.push(seconds),
  });
  t.after(async () => { release(); await client.endAsync(true); for (const socket of sockets) socket.destroy(); server.close(); });
  await once(client, 'connect');
  await pause(2_700);
  assert.ok(pings >= 2);
  assert.equal(client.connected, true);
  assert.deepEqual(errors, []);
  assert.equal(acks, 0, 'no acknowledgement before persistence');
  assert.equal(wireAcks.length, 0, 'no successful-ack latency before the actual write');
  release();
  await until(() => acks === 30);
  await until(() => wireAcks.length === 30);
  assert.ok(wireAcks.every((seconds) => seconds >= 2), 'ack latency includes the held commit');
  assert.ok(queueWaits.some((seconds) => seconds >= 2), 'queue latency includes waiting behind the held topic');
});

test('failed commits, overflow and old sessions cannot acknowledge new deliveries', async () => {
  const sent: unknown[] = [];
  const failures: string[] = [];
  const stream = {};
  const client = { connected: true, stream, _sendPacket: (packet: unknown, cb?: () => void) => { sent.push(packet); cb?.(); } } as unknown as MqttClient;
  let release!: () => void;
  const commit = new Promise<void>((resolve) => { release = resolve; });
  const intake = installDurableMqttIntake(client, () => commit, (error) => failures.push(error.message), { maxItems: 1 });
  const packet = { cmd: 'publish', qos: 1, messageId: 1, topic: 'test', payload: Buffer.from('one') } as const;
  client.handleMessage(packet, () => (client as any)._sendPacket({ cmd: 'puback', messageId: 1 }));
  client.handleMessage({ ...packet, messageId: 2 }, (error) => { assert.match(error!.message, /QUEUE_FULL/); });
  assert.deepEqual(failures, ['MQTT_DURABLE_QUEUE_FULL']);
  (client as any).stream = {};
  release();
  await intake.drain();
  assert.deepEqual(sent, [], 'previous session commit cannot acknowledge reused IDs');
  const failed = installDurableMqttIntake(client, async () => { throw new Error('DB unavailable'); }, (error) => failures.push(error.message));
  client.handleMessage(packet, () => (client as any)._sendPacket({ cmd: 'puback', messageId: 1 }));
  await failed.drain();
  assert.equal(failures.at(-1), 'DB unavailable');
  assert.deepEqual(sent, []);
});

test('wire: QoS 0 packets without message IDs receive independent RAM admission claims', async (t) => {
  const sockets = new Set<net.Socket>();
  let acknowledgements = 0;
  const server = net.createServer((socket) => {
    sockets.add(socket);
    const parser = mqttPacket.parser();
    socket.on('data', (data) => parser.parse(data));
    parser.on('packet', (packet) => {
      if (packet.cmd === 'connect') {
        socket.write(mqttPacket.generate({ cmd: 'connack', returnCode: 0, sessionPresent: false }));
        for (const payload of ['first', 'second']) {
          socket.write(mqttPacket.generate({ cmd: 'publish', topic: 'owned/packets', payload,
            qos: 0, dup: false, retain: false }));
        }
      }
      if (packet.cmd === 'puback') acknowledgements++;
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const keys: string[] = [];
  const errors: string[] = [];
  const client = mqtt.connect(`mqtt://127.0.0.1:${(server.address() as net.AddressInfo).port}`, { reconnectPeriod: 0 });
  client.on('error', (error) => errors.push(error.message));
  const intake = installDurableMqttIntake(client, async (packet) => {
    assert.equal(packet.messageId, undefined);
    keys.push(ramMqttDeliveryKey({ clientId: 'owned-qos0-fixture', qos: packet.qos!,
      messageId: packet.messageId, topic: packet.topic, payload: Buffer.from(packet.payload), observationKey: 'fixture' }));
  }, (error) => errors.push(error.message));
  t.after(async () => {
    await client.endAsync(true);
    for (const socket of sockets) socket.destroy();
    server.close();
  });
  await until(() => keys.length === 2);
  await intake.drain();
  assert.notEqual(keys[0], keys[1]);
  assert.equal(acknowledgements, 0);
  assert.deepEqual(errors, []);
});

test('submitted writes overlap within the bound and release wire ACKs in topic order', async () => {
  const sent: number[] = [], started: number[] = [];
  const client = { connected: true, stream: {}, _sendPacket: (p: { messageId: number }) => sent.push(p.messageId) } as unknown as MqttClient;
  const commits = Array.from({ length: 4 }, () => Promise.withResolvers<void>());
  const intake = installDurableMqttIntake(client, async (packet, order) => {
    const id = packet.messageId!;
    started.push(id);
    if (id !== 3) order.submitted();
    await commits[id - 1]!.promise;
  }, assert.fail, { concurrency: 2 });
  for (let id = 1; id <= 4; id++) {
    const packet = { cmd: 'publish', qos: 1, messageId: id, topic: 'owned/packets', payload: Buffer.alloc(0) } as const;
    client.handleMessage(packet, () => (client as any)._sendPacket({ cmd: 'puback', messageId: id }));
  }
  await until(() => started.length === 2);
  commits[1]!.resolve();
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(sent, []);
  assert.deepEqual(started, [1, 2]);
  commits[0]!.resolve();
  await until(() => started.length === 3);
  assert.deepEqual(sent, [1, 2]);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(started, [1, 2, 3], 'ordinary handlers hold their topic through completion');
  commits[2]!.resolve();
  await until(() => started.length === 4);
  commits[3]!.resolve();
  await intake.drain();
  assert.deepEqual(sent, [1, 2, 3, 4]);
});

test('a failed preceding write withholds subsequent wire acknowledgements on the failed stream', async () => {
  const sent: number[] = [], failures: string[] = [];
  const client = { connected: true, stream: {}, _sendPacket: (p: { messageId: number }) => sent.push(p.messageId) } as unknown as MqttClient;
  const first = Promise.withResolvers<void>(), secondStarted = Promise.withResolvers<void>();
  const intake = installDurableMqttIntake(client, async (packet, order) => {
    if (packet.messageId === 1) { order.submitted(); await first.promise; }
    else secondStarted.resolve();
  }, error => failures.push(error.message));
  for (const id of [1, 2]) {
    const packet = { cmd: 'publish', qos: 1, messageId: id, topic: 'owned/packets', payload: Buffer.alloc(0) } as const;
    client.handleMessage(packet, () => (client as any)._sendPacket({ cmd: 'puback', messageId: id }));
  }
  await secondStarted.promise;
  first.reject(new Error('commit failed'));
  await intake.drain();
  assert.deepEqual(sent, []);
  assert.deepEqual(failures, ['commit failed']);
});
