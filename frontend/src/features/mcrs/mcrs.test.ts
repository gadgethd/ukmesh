import assert from 'node:assert/strict';
import test from 'node:test';
import { readFirmwareCatalog } from './firmware.js';
import { readWifiStatus, signChallenge, withMcrsConsole } from './serial.js';
import { repeaterSettingsError, writeMqttSettings, writeRepeaterSettings, type RepeaterSettings } from './settings.js';

const key = 'AB'.repeat(32);
const settings: RepeaterSettings = {
  ssid: 'Example network', wifiPassword: 'example-wifi', name: 'Example repeater',
  adminPassword: 'example-admin', confirmPassword: 'example-admin', region: 'eng-ne',
  ownerInfo: '', latitude: '', longitude: '', iata: 'NCL',
};

function fakeConsole(replies: Record<string, string> = {}) {
  const commands: string[] = [];
  let closed = false;
  let stream!: ReadableStreamDefaultController<Uint8Array>;
  const encoder = new TextEncoder();
  const port = {
    open: async () => {},
    close: async () => { closed = true; },
    readable: new ReadableStream<Uint8Array>({ start(controller) { stream = controller; } }),
    writable: new WritableStream<Uint8Array>({ write(bytes) {
      const command = new TextDecoder().decode(bytes).replace(/\r$/, '');
      commands.push(command);
      const reply = replies[command] ?? 'OK';
      const output = encoder.encode(command + '\r\n' + reply + '\r\n');
      stream.enqueue(output.slice(0, output.length - 5));
      stream.enqueue(output.slice(output.length - 5));
    } }),
  };
  return { commands, run: <T>(body: Parameters<typeof withMcrsConsole<T>>[1]) => withMcrsConsole(port, body), closed: () => closed };
}

test('only bounded, known firmware images resolve from the catalog', () => {
  const revision = 'a'.repeat(40);
  const image = { sha256: 'c'.repeat(64), bytes: 500_000 };
  assert.deepEqual(readFirmwareCatalog({ revision, images: {
    'heltec-v4': image, 'heltec-v3': { ...image, bytes: 0x220001 }, other: image,
  } }), { 'heltec-v4': { revision, ...image } });
  assert.throws(() => readFirmwareCatalog({ revision: '../other', images: {} }));
});

test('device settings reject injected commands, truncated credentials and incomplete public coordinates', () => {
  assert.equal(repeaterSettingsError(settings), undefined);
  for (const invalid of [
    { ssid: 'Example\rreboot' }, { name: 'á'.repeat(16) }, { adminPassword: 'meshcore', confirmPassword: 'meshcore' },
    { wifiPassword: ' trailing ' }, { confirmPassword: 'different-password' }, { iata: 'NC1' }, { latitude: '1.23' },
    { region: 'x\ny' },
  ]) assert.ok(repeaterSettingsError({ ...settings, ...invalid }));
});

test('the console applies Wi-Fi and radio settings in order, then reboots', async () => {
  const console = fakeConsole({ 'get public.key': '> ' + key, 'region default eng-ne': 'Default scope is now eng-ne' });
  await console.run(command => writeRepeaterSettings(command, key, settings));
  assert.deepEqual(console.commands, [
    'get public.key', 'set wifi.ssid Example network', 'set wifi.pass example-wifi', 'set password example-admin',
    'set name Example repeater', 'set radio 869.618,62.5,8,8', 'set tx 14', 'set dutycycle 10',
    'region put eng-ne', 'region allowf eng-ne', 'region default eng-ne', 'reboot',
  ]);
  assert.ok(console.closed());
});

test('MQTT configuration stops on a different device or while DHCP is pending', async () => {
  const other = fakeConsole({ 'get public.key': '> ' + 'CD'.repeat(32) });
  await assert.rejects(other.run(command => writeMqttSettings(command, key, 'NCL', 'example', 'a'.repeat(24))), /different repeater/);
  assert.deepEqual(other.commands, ['get public.key']);
  const pending = fakeConsole({
    'get public.key': '> ' + key, 'wifi status': 'Connected to Example network\nIP: unavailable (DHCP pending/lost), Signal: -34 dBm',
  });
  await assert.rejects(pending.run(command => writeMqttSettings(command, key, 'NCL', 'example', 'a'.repeat(24))), /Connect the repeater to Wi-Fi/);
  assert.deepEqual(pending.commands, ['get public.key', 'wifi status']);
});

test('MQTT connects only to the verified DEV WebSocket endpoint after saving settings', async () => {
  const console = fakeConsole({
    'get public.key': '> ' + key, 'wifi status': 'Connected to Example network\nIP: 192.0.2.2, Signal: -34 dBm',
  });
  await console.run(command => writeMqttSettings(command, key, 'NCL', 'example', 'a'.repeat(24)));
  assert.deepEqual(console.commands.slice(2), [
    'set mqtt.1.host ""', 'set mqtt.1.auth password', 'set mqtt.1.username example',
    'set mqtt.1.password ' + 'a'.repeat(24), 'set mqtt.1.iata NCL',
    'set mqtt.1.topic.root meshcore-test/{IATA}/{PUBLIC_KEY}/packets',
    'set mqtt.1.host wss://dev.ukmesh.com/mqtt', 'mqtt restart',
  ]);
});

test('serial replies support fragmentation and do not expose rejected secrets', async () => {
  const digest = '1'.repeat(64);
  const signature = '2'.repeat(128);
  const console = fakeConsole({
    'get public.key': '> ' + key,
    ['mqtt enroll ' + digest]: '-> ' + signature,
    'wifi status': 'Connected to Another SSID\nIP: 192.0.2.2, Signal: -60 dBm',
    'set password example-admin': 'Error: example-admin',
  });
  await console.run(async command => {
    assert.equal(await signChallenge(command, key, digest), signature);
    assert.equal(await readWifiStatus(command, settings.ssid), false);
    await assert.rejects(writeRepeaterSettings(command, key, settings), error =>
      error instanceof Error && error.message.includes('saving the admin password') && !error.message.includes('example-admin'));
  });
});
