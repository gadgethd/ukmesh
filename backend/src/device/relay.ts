import { createHmac, timingSafeEqual } from 'node:crypto';
import { readFileSync } from 'node:fs';
import mqtt from 'mqtt';
import { DeviceError, network } from './config.js';
import { outcomes } from './metrics.js';
import type { Lease } from './sessions.js';
import type { Accepted } from './wire.js';

export const relayTopic = 'ukmesh-device/v1/accepted';
export type Delivery = {
  key: string; session: string; iata: string; sequence: number; receivedAt: number;
  topic: string; payload: string;
};
export function relaySecret(name: string) {
  const path = process.env['UKMESH_DEVICE_' + name + '_FILE'];
  const secret = path ? readFileSync(path, 'utf8').trim() : '';
  if (secret.length < 32) throw new DeviceError('relay_configuration');
  return secret;
}
export function relayClient(role: 'gateway'|'connector', clientId = (network === 'test' ? 'dev' : 'ukmesh') + '-device-' + role) {
  const url = process.env['UKMESH_DEVICE_RELAY'];
  if (!url || !/^mqtt:\/\/(?:device-broker:1883|127\.0\.0\.1:\d{4,5})$/.test(url)) throw new DeviceError('relay_configuration');
  const client = mqtt.connect(url, {
    username: role, password: relaySecret(role.toUpperCase()), clientId,
    reconnectPeriod: 2500, connectTimeout: 5000, clean: true, resubscribe: false, queueQoSZero: false,
  });
  client.on('error', () => outcomes.inc({ operation: role, outcome: 'relay_error' }));
  return client;
}

// The only writer and the read-only connector have separate broker identities.
// Seal the exact bytes at the gateway, never accepting identity fields in radio JSON.
export function seal(secret: string, lease: Lease, packet: Accepted, sequence: number, receivedAt: number) {
  const payload = Buffer.from(JSON.stringify({
    key: lease.key, session: lease.id, iata: lease.iata, sequence, receivedAt,
    topic: packet.topic, payload: packet.payload.toString('utf8'),
  } satisfies Delivery));
  return Buffer.concat([createHmac('sha256', secret).update(payload).digest(), payload]);
}
export function unseal(secret: string, message: Buffer): Delivery {
  if (message.length < 33 || message.length > 8192) throw new DeviceError('relay_size');
  const data = message.subarray(32);
  if (!timingSafeEqual(message.subarray(0,32), createHmac('sha256', secret).update(data).digest())) {
    throw new DeviceError('relay_signature');
  }
  return JSON.parse(data.toString('utf8')) as Delivery;
}
