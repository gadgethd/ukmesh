// Exercise the built plugin and password-file auth on an owned loopback broker.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { Socket } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import mqtt from 'mqtt';

const image = process.env.ENROLLMENT_BROKER_IMAGE ?? 'ukmesh-enrollment-broker:test';
const broker = 'enrollment-continuity-' + randomBytes(6).toString('hex');
const run = promisify(execFile);
const password = () => randomBytes(18).toString('base64url');
const readers = [
  { user: 'manual-reader', password: password() },
  { user: 'enrolled-reader', password: password() },
];
const topic = 'fixture/check';

async function docker(args) {
  // Even a failed subprocess must not print the generated fixture passwords.
  try { return (await run('docker', args, { timeout: 15000 })).stdout.trim(); }
  catch { throw Error('Broker fixture command failed: ' + args[0]); }
}

const clients = [];
let brokerStarted = false;
try {
  await docker(['run', '--rm', '-d', '--name', broker, '-p', '127.0.0.1::1883',
    '--user', '0', '--entrypoint', 'sh', image, '-ec', `
      cd /mosquitto/config
      mkdir -p enrolled-users
      touch enrolled-users/enrolled-reader
      mosquitto_passwd -c -b passwd manual-reader "$1"
      mosquitto_passwd -b passwd enrolled-reader "$2"
      printf 'user manual-reader\\ntopic read fixture/check\\nuser enrolled-reader\\ntopic read fixture/check\\n' >acl
      printf '%s\\n' 'global_plugin /usr/lib/ukmesh_session_scope.so' 'listener 1883' \
        'allow_anonymous false' 'password_file /mosquitto/config/passwd' 'acl_file /mosquitto/config/acl' >/tmp/broker.conf
      chown -R mosquitto:mosquitto /mosquitto/config /mosquitto/log
      exec mosquitto -c /tmp/broker.conf
    `, 'sh', ...readers.map(reader => reader.password)]);
  brokerStarted = true;
  // Wait for the listener before connecting the two non-reconnecting readers.
  await docker(['exec', broker, 'sh', '-ec', `
    for n in $(seq 1 50); do
      if mosquitto_sub -V mqttv5 -h 127.0.0.1 -u manual-reader -P "$1" -t fixture/check -E; then exit 0; fi
      sleep .1
    done
    exit 1
  `, 'sh', readers[0].password]);
  const address = await docker(['port', broker, '1883/tcp']);
  for (const reader of readers) {
    const client = mqtt.connect('mqtt://' + address, {
      username: reader.user, password: reader.password, clientId: 'test-' + reader.user,
      manualConnect: true, reconnectPeriod: 0, protocolVersion: 5,
    });
    clients.push(client);
    const connected = once(client, 'connect', { signal: AbortSignal.timeout(5000) });
    client.connect();
    await connected;
    const socket = client.stream;
    assert.ok(socket instanceof Socket);
    const [grant] = await client.subscribeAsync(topic, { qos: 1 });
    assert.equal(grant.qos, 1);
    reader.socket = socket;
    reader.received = [];
    client.on('message', (receivedTopic, message) => {
      if (receivedTopic === topic) reader.received.push(message.toString());
    });
  }

  const expected = [];
  for (const [user, enrolled] of [['new-manual', false], ['new-enrolled', true]]) {
    const secret = password();
    await docker(['exec', '-u', '0', broker, 'sh', '-ec', `
      cd /mosquitto/config
      if [ "$3" = true ]; then touch "enrolled-users/$1"; fi
      mosquitto_passwd -b passwd "$1" "$2"
      printf 'user %s\\ntopic write fixture/check\\n' "$1" >>acl
      chown mosquitto:mosquitto passwd
      kill -HUP 1
    `, 'sh', user, secret, String(enrolled)]);
    // Publishing is the readiness probe for the newly created account.
    await docker(['exec', broker, 'sh', '-ec', `
      for n in $(seq 1 50); do
        if mosquitto_pub -V mqttv5 -h 127.0.0.1 -u "$1" -P "$2" -t fixture/check -q 1 -m "$1"; then exit 0; fi
        sleep .1
      done
      exit 1
    `, 'sh', user, secret]);
    expected.push(user);
    for (let i = 0; i < 100 && readers.some(r => r.received.length < expected.length); i++) await delay(25);
    for (const [i, reader] of readers.entries()) {
      assert.equal(clients[i].connected, true, reader.user + ' disconnected during reload');
      assert.equal(clients[i].stream, reader.socket, reader.user + ' changed TCP sockets');
      assert.equal(reader.socket.destroyed, false);
      assert.deepEqual(reader.received, expected);
    }
  }
  // A real credential rotation must still run password-file reauthentication.
  const revoked = once(clients[1], 'close', { signal: AbortSignal.timeout(5000) });
  await docker(['exec', '-u', '0', broker, 'sh', '-ec', `
    mosquitto_passwd -b /mosquitto/config/passwd enrolled-reader "$1"
    chown mosquitto:mosquitto /mosquitto/config/passwd
    kill -HUP 1
  `, 'sh', password()]);
  await revoked;
  assert.equal(clients[0].connected, true);
  console.log('Both subscribers kept their TCP sockets across account creation. Credential rotation closed the affected session.');
} finally {
  await Promise.allSettled(clients.map(client => client.endAsync(true)));
  if (brokerStarted) await docker(['rm', '-f', broker]);
}
